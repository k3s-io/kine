package pgsql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/k3s-io/kine/pkg/dialer"
	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/drivers/generic"
	"github.com/k3s-io/kine/pkg/logstructured"
	"github.com/k3s-io/kine/pkg/logstructured/sqllog"
	"github.com/k3s-io/kine/pkg/query"
	"github.com/k3s-io/kine/pkg/server"
	"github.com/k3s-io/kine/pkg/tls"
	"github.com/k3s-io/kine/pkg/util"
	"github.com/sirupsen/logrus"
)

const (
	defaultDSN           = "postgres://postgres:postgres@localhost/"
	insertConflictClause = "ON CONFLICT (name, prev_revision) DO NOTHING"

	// The newest row supplies both the compare revision and the previous value.
	// The unique (name, prev_revision) index still arbitrates concurrent writers.
	insertReturningSQL = `
		WITH op AS (SELECT CAST(? AS INTEGER) AS bits, CAST(? AS BIGINT) AS previous_id)
		INSERT INTO kine(name, created, deleted, create_revision, prev_revision, lease, value, old_value)
		SELECT ?, ?, ?,
			CASE WHEN latest.deleted = 0 THEN COALESCE(NULLIF(latest.create_revision, 0), op.previous_id) ELSE 0 END,
			?, ?, ?, CASE WHEN latest.deleted = 0 THEN latest.value END
		FROM op LEFT JOIN (
			SELECT id, deleted, create_revision, value FROM kine WHERE name = ? ORDER BY id DESC LIMIT 1
		) AS latest ON TRUE
		WHERE COALESCE(latest.id, 0) = ?
		  AND CASE WHEN COALESCE(latest.deleted, 1) = 1 THEN op.bits = 2 ELSE op.bits < 2 END
		` + insertConflictClause + ` RETURNING id`
)

var (
	schema = []string{
		`CREATE TABLE IF NOT EXISTS kine
 			(
				id BIGSERIAL PRIMARY KEY,
				name text COLLATE "C",
				created INTEGER,
				deleted INTEGER,
				create_revision BIGINT,
				prev_revision BIGINT,
 				lease INTEGER,
 				value bytea,
 				old_value bytea
 			);`,

		`CREATE INDEX IF NOT EXISTS kine_name_index ON kine (name)`,
		`CREATE INDEX IF NOT EXISTS kine_name_id_index ON kine (name,id)`,
		`CREATE INDEX IF NOT EXISTS kine_id_deleted_index ON kine (id,deleted)`,
		`CREATE INDEX IF NOT EXISTS kine_prev_revision_index ON kine (prev_revision)`,
		`CREATE UNIQUE INDEX IF NOT EXISTS kine_name_prev_revision_uindex ON kine (name, prev_revision)`,
		`CREATE INDEX IF NOT EXISTS kine_list_query_index on kine(name, id DESC, deleted)`,
	}

	listFmt = `
		WITH
		ikv AS (%s),
		ckv AS (SELECT * FROM (%s) AS current_rev, (%s) AS compact_rev),
		mkv AS (SELECT %s FROM kine INNER JOIN ikv USING (id) WHERE (ikv_deleted = 0 OR ?) ORDER BY ikv_name ASC %s),
		fkv AS (SELECT * FROM mkv UNION ALL SELECT %s WHERE NOT EXISTS (SELECT * FROM mkv))
		SELECT * from ckv, fkv ORDER BY name ASC
		`
	// use a subquery to extract `name, id DESC, deleted` so that the postgres
	// query planner will make use of kine_list_query_index; by default the `MAX(id)`
	// plans as a separate group aggregate which will not use the index.
	distinctNameSQL = `
		SELECT DISTINCT ON (name) name AS ikv_name, id, deleted AS ikv_deleted
		FROM kine
		WHERE name >= ? AND name < ? %s
		ORDER BY ikv_name ASC, id DESC`

	listSQL    = fmt.Sprintf(listFmt, distinctNameSQL, generic.CurrentRevSQL, generic.CompactRevSQL, generic.Columns, query.LimitToken, generic.Nulls(generic.Columns))
	listValSQL = fmt.Sprintf(listFmt, distinctNameSQL, generic.CurrentRevSQL, generic.CompactRevSQL, generic.WithVal, query.LimitToken, generic.Nulls(generic.WithVal))

	schemaMigrations = []string{
		`ALTER TABLE kine ALTER COLUMN id SET DATA TYPE BIGINT, ALTER COLUMN create_revision SET DATA TYPE BIGINT, ALTER COLUMN prev_revision SET DATA TYPE BIGINT; ALTER SEQUENCE kine_id_seq AS BIGINT`,
		// It is important to set the collation to "C" to ensure that LIKE and COMPARISON
		// queries use the index.
		`ALTER TABLE kine ALTER COLUMN name SET DATA TYPE TEXT COLLATE "C" USING name::TEXT COLLATE "C"`,
	}
	createDB = `CREATE DATABASE "%s";`
)

// A key is live at the requested revision if its newest row is also its
// newest live row. Both maxima can be computed in one pass over the range.
func countSQL(where string, historical bool) string {
	revisions := "(" + generic.CurrentRevSQL + ")"
	if historical {
		revisions += ", (" + generic.CompactRevSQL + ")"
	}
	return fmt.Sprintf(`
		SELECT %s, COUNT(*)
		FROM (
			SELECT name FROM kine %s GROUP BY name
			HAVING MAX(id) = MAX(CASE WHEN deleted = 0 THEN id END) OR ?
		) AS counted_keys`, revisions, where)
}

// New creates a new server.Backend using the pgsql driver.
// Note that the passed drivers.Config may be mutated and should not be reused to create multiple backends.
func New(ctx context.Context, wg *sync.WaitGroup, cfg *drivers.Config) (bool, server.Backend, error) {
	dialect, err := openDialect(ctx, wg, cfg)
	if err != nil {
		return false, nil, err
	}
	log := sqllog.New(dialect, wg, cfg)
	backend := logstructured.New(log)
	if !dialect.isCockroach {
		return true, &postgresBackend{LogStructured: backend, log: log}, nil
	}
	return true, backend, nil
}

type postgresDialect struct {
	*generic.Generic
	isCockroach bool
}

func isRevisionConflict(err error) bool {
	pgErr, ok := err.(*pgconn.PgError)
	return ok && pgErr.Code == pgerrcode.UniqueViolation && pgErr.ConstraintName == "kine_pkey"
}

func (d *postgresDialect) Fill(ctx context.Context, revision int64) error {
	err := d.Generic.Fill(ctx, revision)
	if isRevisionConflict(err) {
		// A writer already occupied this revision, so there is no gap to fill.
		return nil
	}
	return err
}

func openDialect(ctx context.Context, wg *sync.WaitGroup, cfg *drivers.Config) (*postgresDialect, error) {
	config, err := prepareConfig(cfg.DataSourceName, cfg.BackendTLSConfig)
	if err != nil {
		return nil, err
	}

	connector := stdlib.GetConnector(*config)
	if err := createDBIfNotExist(ctx, config, connector); err != nil {
		return nil, err
	}

	opts := query.Options{
		ParamCharacter: "$",
		Numbered:       true,
		IntegerType:    "INTEGER",
		ConflictPost:   insertConflictClause,
	}
	dialect, err := generic.OpenDB(ctx, wg, "pgx", connector, cfg.ConnectionPoolConfig, opts, cfg.MetricsRegisterer)
	if err != nil {
		return nil, err
	}

	dialect.GetSizeSQL = query.New(`SELECT pg_total_relation_size('kine')`, opts, "GetSize")
	dialect.CompactSQL = query.New(`
		DELETE FROM kine AS kv
		USING	(
			SELECT kp.prev_revision AS id
			FROM kine AS kp
			WHERE
				kp.name != 'compact_rev_key' AND
				kp.prev_revision != 0 AND
				kp.id > $1 AND
				kp.id <= $2
			UNION ALL
			SELECT kd.id AS id
			FROM kine AS kd
			WHERE
				kd.deleted != 0 AND
				kd.id > $3 AND
				kd.id <= $4
		) AS ks
		WHERE kv.id = ks.id`, opts, "Compact")
	// Push the row limit into the key selection; see listFmt.
	dialect.ListCurrentSQL = query.New(fmt.Sprintf(listSQL, ""), opts, "ListCurrent")
	dialect.ListCurrentValSQL = query.New(fmt.Sprintf(listValSQL, ""), opts, "ListCurrentVal")
	dialect.GetRevisionAfterSQL = query.New(fmt.Sprintf(listSQL, "AND id <= ?"), opts, "GetRevisionAfter")
	dialect.GetRevisionAfterValSQL = query.New(fmt.Sprintf(listValSQL, "AND id <= ?"), opts, "GetRevisionAfterVal")
	dialect.FillRetryDuration = time.Millisecond + 5
	dialect.InsertRetry = isRevisionConflict
	dialect.TranslateErr = func(err error) error {
		if err, ok := err.(*pgconn.PgError); ok && err.Code == pgerrcode.UniqueViolation {
			return server.ErrKeyExists
		}
		return err
	}
	dialect.ErrCode = func(err error) string {
		if err == nil {
			return ""
		}
		if err, ok := err.(*pgconn.PgError); ok {
			return err.Code
		}
		return err.Error()
	}
	dialect.TranslateStartKeyFunc = func(startKey string) string {
		// replace trailing null with 0x1a (substitute) as postgres does not allow null byte in UTF8 strings
		if s, ok := strings.CutSuffix(startKey, "\x00"); ok {
			return s + "\x1a"
		}
		return startKey
	}
	var version string
	if err := dialect.DB.QueryRowContext(ctx, "SELECT version()").Scan(&version); err != nil {
		return nil, fmt.Errorf("query database version: %w", err)
	}
	isCockroach := strings.Contains(strings.ToLower(version), "cockroachdb")
	dialect.AfterSingleOldValSQL = query.New(generic.AfterSQL("name = ? AND id > ?"), opts, "AfterSingleOldVal")
	const keyRange = "WHERE name >= ? AND name < ?"
	dialect.CountAllCurrentSQL = query.New(countSQL("", false), opts, "CountAllCurrent")
	dialect.CountCurrentSQL = query.New(countSQL(keyRange, false), opts, "CountCurrent")
	dialect.CountAllRevisionSQL = query.New(countSQL("WHERE id <= ?", true), opts, "CountAllRevision")
	dialect.CountRevisionSQL = query.New(countSQL(keyRange+" AND id <= ?", true), opts, "CountRevision")
	if !isCockroach {
		dialect.InsertReturningSQL = query.New(insertReturningSQL, opts, "InsertReturning")
	}
	if err := setup(dialect.DB, isCockroach); err != nil {
		return nil, err
	}

	if isCockroach {
		// At SERIALIZABLE, CockroachDB can reject a batch at commit if its timestamp advances
		// and concurrent writes max(id) or it has too many reads to replay (#850).
		// READ COMMITTED avoids that read refresh, and the FOR UPDATE lock serializes compactors.
		// PostgreSQL could use the same locking read at READ COMMITTED but for now
		// Keep its existing SERIALIZABLE transaction snapshot isolation
		cfg.CompactIsolation = sql.LevelReadCommitted
		dialect.CompactRevSQL = dialect.CompactRevSQL.Appendf("FOR UPDATE")
	}
	return &postgresDialect{Generic: dialect, isCockroach: isCockroach}, nil
}

func setup(db *sql.DB, isCockroach bool) error {
	logrus.Infof("Configuring database table schema and indexes, this may take a moment...")

	for _, stmt := range schema {
		if isCockroach {
			// CockroadDB does not seem to support "C" as a collation
			// It looks like it's using golang.org/x/text/language and ends up calling something like v, err := language.Parse("C")
			// which parses it as a BCP47 language tag instead of a collation.
			stmt = strings.ReplaceAll(stmt, ` COLLATE "C"`, "")
		}
		logrus.Tracef("SETUP EXEC : %v", query.Strip(stmt))
		if _, err := db.Exec(stmt); err != nil {
			return err
		}
	}

	// Run enabled schama migrations.
	// Note that the schema created by the `schema` var is always the latest revision;
	// migrations should handle deltas between prior schema versions.
	schemaVersion, _ := strconv.ParseUint(os.Getenv("KINE_SCHEMA_MIGRATION"), 10, 64)
	for i, stmt := range schemaMigrations {
		if i >= int(schemaVersion) {
			break
		}
		if isCockroach {
			stmt = strings.ReplaceAll(stmt, ` COLLATE "C"`, "")
		}
		if stmt == "" {
			continue
		}
		logrus.Tracef("SETUP EXEC MIGRATION %d: %v", i, query.Strip(stmt))
		if _, err := db.Exec(stmt); err != nil {
			return err
		}
	}

	logrus.Infof("Database tables and indexes are up to date")
	return nil
}

func createDBIfNotExist(ctx context.Context, config *pgx.ConnConfig, connector driver.Connector) error {
	createConfig := config.Copy()
	createConfig.Database = "postgres"
	connector = stdlib.GetConnector(*createConfig)
	conn, err := connector.Connect(ctx)
	if err != nil {
		logrus.Warnf("failed to ensure existence of database %s: unable to connect to default postgres database: %v", createConfig.Database, err)
		return nil
	}
	conn.Close()

	db := sql.OpenDB(connector)
	defer db.Close()

	var exists bool
	err = db.QueryRow("SELECT 1 FROM pg_database WHERE datname = $1", config.Database).Scan(&exists)
	if err != nil && err != sql.ErrNoRows {
		logrus.Warnf("failed to check existence of database %s, going to attempt create: %v", config.Database, err)
	}

	if !exists {
		stmt := fmt.Sprintf(createDB, config.Database)
		logrus.Tracef("SETUP EXEC : %v", query.Strip(stmt))
		if _, err = db.Exec(stmt); err != nil {
			logrus.Warnf("failed to create database %s: %v", config.Database, err)
		} else {
			logrus.Tracef("created database: %s", config.Database)
		}
	}
	return nil
}

func prepareConfig(dataSourceName string, tlsInfo tls.Config) (*pgx.ConnConfig, error) {
	if len(dataSourceName) == 0 {
		dataSourceName = defaultDSN
	} else {
		dataSourceName = "postgres://" + dataSourceName
	}
	u, err := util.ParseURL(dataSourceName)
	if err != nil {
		return nil, err
	}
	if len(u.Path) == 0 || u.Path == "/" {
		u.Path = "/kubernetes"
	}

	// makes quoting database and schema reference the same unquoted identifier
	// See: https://www.postgresql.org/docs/12/sql-syntax-lexical.html#:~:text=unquoted%20names%20are%20always%20folded%20to%20lower%20case
	u.Path = strings.ToLower(u.Path)

	queryMap, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return nil, err
	}
	// set up tls dsn
	params := url.Values{}
	sslmode := ""
	if _, ok := queryMap["sslcert"]; tlsInfo.CertFile != "" && !ok {
		params.Add("sslcert", tlsInfo.CertFile)
		sslmode = "verify-full"
	}
	if _, ok := queryMap["sslkey"]; tlsInfo.KeyFile != "" && !ok {
		params.Add("sslkey", tlsInfo.KeyFile)
		sslmode = "verify-full"
	}
	if _, ok := queryMap["sslrootcert"]; tlsInfo.CAFile != "" && !ok {
		params.Add("sslrootcert", tlsInfo.CAFile)
		sslmode = "verify-full"
	}
	if _, ok := queryMap["sslmode"]; !ok && sslmode != "" {
		params.Add("sslmode", sslmode)
	}
	for k, v := range queryMap {
		params.Add(k, v[0])
	}
	u.RawQuery = params.Encode()
	config, err := pgx.ParseConfig(u.String())
	if err != nil {
		return nil, err
	}
	config.DialFunc = dialer.CachingDialer.DialContext
	return config, nil
}

func init() {
	drivers.Register("postgres", New)
	drivers.Register("postgresql", New)
}
