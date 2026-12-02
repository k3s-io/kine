package mysql

import (
	"context"
	cryptotls "crypto/tls"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"

	"github.com/go-sql-driver/mysql"
	"github.com/sirupsen/logrus"

	"github.com/k3s-io/kine/pkg/dialer"
	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/drivers/generic"
	"github.com/k3s-io/kine/pkg/logstructured"
	"github.com/k3s-io/kine/pkg/logstructured/sqllog"
	"github.com/k3s-io/kine/pkg/query"
	"github.com/k3s-io/kine/pkg/server"
)

const (
	defaultUnixDSN = "root@unix(/var/run/mysqld/mysqld.sock)/"
	defaultHostDSN = "root@tcp(127.0.0.1)/"
)

var (
	schema = []string{
		`CREATE TABLE IF NOT EXISTS kine
			(
				id BIGINT UNSIGNED AUTO_INCREMENT,
				name VARCHAR(630) CHARACTER SET ascii,
				created INTEGER,
				deleted INTEGER,
				create_revision BIGINT UNSIGNED,
				prev_revision BIGINT UNSIGNED,
				lease INTEGER,
				value MEDIUMBLOB,
				old_value MEDIUMBLOB,
				PRIMARY KEY (id)
			);`,
		`CREATE INDEX kine_name_index ON kine (name)`,
		`CREATE INDEX kine_name_id_index ON kine (name,id)`,
		`CREATE INDEX kine_id_deleted_index ON kine (id,deleted)`,
		`CREATE INDEX kine_prev_revision_index ON kine (prev_revision)`,
		`CREATE UNIQUE INDEX kine_name_prev_revision_uindex ON kine (name, prev_revision)`,
	}
	schemaMigrations = []string{
		`ALTER TABLE kine MODIFY COLUMN id BIGINT UNSIGNED AUTO_INCREMENT, MODIFY COLUMN create_revision BIGINT UNSIGNED, MODIFY COLUMN prev_revision BIGINT UNSIGNED`,
		// Creating an empty migration to ensure that postgresql and mysql migrations match up
		// with each other for a give value of KINE_SCHEMA_MIGRATION env var
		``,
	}
	createDB = "CREATE DATABASE IF NOT EXISTS `%s`;"
)

func New(ctx context.Context, wg *sync.WaitGroup, cfg *drivers.Config) (bool, server.Backend, error) {
	tlsConfig, err := cfg.BackendTLSConfig.ClientConfig()
	if err != nil {
		return false, nil, err
	}

	if tlsConfig != nil {
		tlsConfig.MinVersion = cryptotls.VersionTLS11
	}

	config, err := prepareConfig(cfg.DataSourceName, tlsConfig)
	if err != nil {
		return false, nil, err
	}

	connector, err := mysql.NewConnector(config)
	if err != nil {
		return false, nil, err
	}

	if err := createDBIfNotExist(ctx, config, connector); err != nil {
		return false, nil, err
	}
	opts := query.Options{
		ParamCharacter: "?",
		IntegerType:    "UNSIGNED",
		ConflictPre:    "IGNORE",
	}
	dialect, err := generic.OpenDB(ctx, wg, "mysql", connector, cfg.ConnectionPoolConfig, opts, cfg.MetricsRegisterer)
	if err != nil {
		return false, nil, err
	}

	dialect.LastInsertID = true
	dialect.GetSizeSQL = query.New(`
		SELECT SUM(data_length + index_length)
		FROM information_schema.TABLES
		WHERE table_schema = DATABASE() AND table_name = 'kine'`,
		opts, "GetSize")
	dialect.CompactSQL = query.New(`
		DELETE kv FROM kine AS kv
		INNER JOIN (
			SELECT kp.prev_revision AS id
			FROM kine AS kp
			WHERE
				kp.name != 'compact_rev_key' AND
				kp.prev_revision != 0 AND
				kp.id > ? AND
				kp.id <= ?
			UNION ALL
			SELECT kd.id AS id
			FROM kine AS kd
			WHERE
				kd.deleted != 0 AND
				kd.id > ? AND
				kd.id <= ?
		) AS ks
		ON kv.id = ks.id`,
		opts, "Compact")
	dialect.TranslateErr = func(err error) error {
		if err, ok := err.(*mysql.MySQLError); ok && err.Number == 1062 {
			return server.ErrKeyExists
		}
		return err
	}
	dialect.TxRetry = func(err error) bool {
		// Error 1020: with innodb_snapshot_isolation=ON, the default as of MariaDB 11.6.2, a locking read fails if a row
		// was committed after the transaction's read view was created. Only a new transaction can get past it.
		var merr *mysql.MySQLError
		return errors.As(err, &merr) && merr.Number == 1020
	}
	dialect.ErrCode = func(err error) string {
		if err == nil {
			return ""
		}
		if err, ok := err.(*mysql.MySQLError); ok {
			return fmt.Sprint(err.Number)
		}
		return err.Error()
	}
	dialect.TranslateStartKeyFunc = func(startKey string) string {
		// replace trailing null with # as mysql latin1 collation does not handle nonprinting characters how we want
		if s, ok := strings.CutSuffix(startKey, "\x00"); ok {
			return s + "#"
		}
		return startKey
	}
	if err := setup(dialect.DB); err != nil {
		return false, nil, err
	}

	return true, logstructured.New(sqllog.New(dialect, wg, cfg)), nil
}

func setup(db *sql.DB) error {
	logrus.Infof("Configuring database table schema and indexes, this may take a moment...")
	var exists bool
	err := db.QueryRow("SELECT 1 FROM information_schema.TABLES WHERE table_schema = DATABASE() AND table_name = ?", "kine").Scan(&exists)
	if err != nil && err != sql.ErrNoRows {
		logrus.Warnf("Failed to check existence of database table %s, going to attempt create: %v", "kine", err)
	}

	if !exists {
		for _, stmt := range schema {
			logrus.Tracef("SETUP EXEC : %v", query.Strip(stmt))
			if _, err := db.Exec(stmt); err != nil {
				if mysqlError, ok := err.(*mysql.MySQLError); !ok || mysqlError.Number != 1061 {
					return err
				}
			}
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
		if stmt == "" {
			continue
		}
		logrus.Tracef("SETUP EXEC MIGRATION %d: %v", i, query.Strip(stmt))
		if _, err := db.Exec(stmt); err != nil {
			if mysqlError, ok := err.(*mysql.MySQLError); !ok || mysqlError.Number != 1061 {
				return err
			}
		}
	}

	logrus.Infof("Database tables and indexes are up to date")
	return nil
}

func createDBIfNotExist(ctx context.Context, config *mysql.Config, connector driver.Connector) error {
	dbName := config.DBName
	db := sql.OpenDB(connector)
	defer db.Close()

	var exists bool
	err := db.QueryRow("SELECT 1 FROM information_schema.SCHEMATA WHERE schema_name = ?", dbName).Scan(&exists)
	if err != nil && err != sql.ErrNoRows {
		logrus.Warnf("failed to check existence of database %s, going to attempt create: %v", dbName, err)
	}

	if !exists {
		stmt := fmt.Sprintf(createDB, dbName)
		logrus.Tracef("SETUP EXEC : %v", query.Strip(stmt))
		if _, err = db.ExecContext(ctx, stmt); err != nil {
			if mysqlError, ok := err.(*mysql.MySQLError); !ok || mysqlError.Number != 1049 {
				return err
			}
			createConfig := config.Clone()
			createConfig.DBName = ""
			connector, err = mysql.NewConnector(createConfig)
			if err != nil {
				return err
			}
			db = sql.OpenDB(connector)
			defer db.Close()
			if _, err = db.ExecContext(ctx, stmt); err != nil {
				return err
			}
		}
	}
	return nil
}

func prepareConfig(dataSourceName string, tlsConfig *cryptotls.Config) (*mysql.Config, error) {
	if len(dataSourceName) == 0 {
		dataSourceName = defaultUnixDSN
		if tlsConfig != nil {
			dataSourceName = defaultHostDSN
		}
	}
	config, err := mysql.ParseDSN(dataSourceName)
	if err != nil {
		return nil, err
	}
	// setting up tlsConfig
	if tlsConfig != nil {
		if err := mysql.RegisterTLSConfig("kine", tlsConfig); err != nil {
			return nil, err
		}
		config.TLSConfig = "kine"
	}
	dbName := "kubernetes"
	if len(config.DBName) > 0 {
		dbName = config.DBName
	}
	config.DBName = dbName
	config.DialFunc = dialer.CachingDialer.DialContext

	if config.Passwd == "" {
		// try AWS RDS IAM authentication
		if err := applyAWSIAMAuth(config, tlsConfig); err != nil {
			return nil, err
		}
	}

	return config, nil
}

func init() {
	drivers.Register("mysql", New)
}
