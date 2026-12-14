package generic

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/Rican7/retry/backoff"
	"github.com/Rican7/retry/strategy"
	"github.com/k3s-io/kine/pkg/metrics"
	"github.com/k3s-io/kine/pkg/query"
	"github.com/k3s-io/kine/pkg/server"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/sirupsen/logrus"
)

const (
	defaultMaxIdleConns = 20 // database/sql default is 2, but profiling suggests that kine needs ~10-15 connections available under moderate load
)

// explicit interface check
var _ server.Dialect = (*Generic)(nil)

var (
	Columns    = "id, name, created, deleted, create_revision, prev_revision, lease"
	WithVal    = Columns + ", value"
	WithOldVal = WithVal + ", old_value"
	ListFmt    = `
		WITH
		ikv AS (%s),
		ckv AS (SELECT * FROM (%s) AS current_rev, (%s) AS compact_rev),
		mkv AS (SELECT id FROM kine INNER JOIN ikv USING (id) WHERE (deleted = 0 OR ?)),
		fkv AS (SELECT id FROM mkv UNION ALL SELECT NULL WHERE NOT EXISTS (SELECT * FROM mkv))
		SELECT ckv.*, %s FROM ckv, fkv LEFT JOIN kine AS k ON k.id = fkv.id ORDER BY k.name ASC
		`
	insertSQL = `
		INSERT %s INTO kine(name, created, deleted, create_revision, prev_revision, lease, value, old_value)
		WITH
		op AS (SELECT CAST(? AS %s) AS bits),
		ikv AS (SELECT id, deleted, COALESCE(NULLIF(create_revision, 0), id) AS create_revision, value FROM kine WHERE id = ?),
		dkv AS (SELECT create_revision, value FROM ikv WHERE deleted = 0)
		SELECT ?, ?, ?, COALESCE((SELECT create_revision FROM dkv), 0), ?, ?, ?, (SELECT value FROM dkv)
		WHERE COALESCE((SELECT MAX(id) FROM kine WHERE name = ?), 0) = ?
		  AND (SELECT CASE WHEN COALESCE((SELECT deleted FROM ikv), 1) = 1 THEN (SELECT bits = 2 FROM op) ELSE (SELECT bits < 2 FROM op) END) %s
		`
	CurrentRevSQL = `SELECT MAX(id) AS current_rev FROM kine`
	CompactRevSQL = `SELECT prev_revision AS compact_rev FROM kine
		WHERE name = 'compact_rev_key' AND prev_revision IS NOT NULL
		ORDER BY prev_revision DESC LIMIT 1`
	BetweenNameSQL = `SELECT MAX(id) AS id FROM kine WHERE name >= ? AND name < ? %s GROUP BY name`
	EqualsNameSQL  = `SELECT MAX(id) AS id FROM kine WHERE name = ? %s`
	AnyNameSQL     = `SELECT MAX(id) AS id FROM kine %s GROUP BY name`

	allSQL     = fmt.Sprintf(ListFmt, AnyNameSQL, CurrentRevSQL, CompactRevSQL, Qualify("k", Columns))
	allValSQL  = fmt.Sprintf(ListFmt, AnyNameSQL, CurrentRevSQL, CompactRevSQL, Qualify("k", WithVal))
	listSQL    = fmt.Sprintf(ListFmt, BetweenNameSQL, CurrentRevSQL, CompactRevSQL, Qualify("k", Columns))
	listValSQL = fmt.Sprintf(ListFmt, BetweenNameSQL, CurrentRevSQL, CompactRevSQL, Qualify("k", WithVal))
	getSQL     = fmt.Sprintf(ListFmt, EqualsNameSQL, CurrentRevSQL, CompactRevSQL, Qualify("k", Columns))
	getValSQL  = fmt.Sprintf(ListFmt, EqualsNameSQL, CurrentRevSQL, CompactRevSQL, Qualify("k", WithVal))
)

type ErrRetry func(error) bool
type TranslateErr func(error) error
type ErrCode func(error) string
type SubstituteFunc func(string) string

type ConnectionPoolConfig struct {
	MaxIdle     int           // zero means defaultMaxIdleConns; negative means 0
	MaxOpen     int           // <= 0 means unlimited
	MaxLifetime time.Duration // maximum amount of time a connection may be reused
	MaxIdleTime time.Duration // maximum amount of time a connection may remain idle
}

type Generic struct {
	sync.Mutex

	LockWrites              bool
	LastInsertID            bool
	DB                      *sql.DB
	GetSingleSQL            *query.Named
	GetSingleValSQL         *query.Named
	AllCurrentSQL           *query.Named
	AllCurrentValSQL        *query.Named
	ListCurrentSQL          *query.Named
	ListCurrentValSQL       *query.Named
	ListRevisionStartSQL    *query.Named
	ListRevisionStartValSQL *query.Named
	GetRevisionAfterSQL     *query.Named
	GetRevisionAfterValSQL  *query.Named
	CountAllCurrentSQL      *query.Named
	CountCurrentSQL         *query.Named
	CountAllRevisionSQL     *query.Named
	CountRevisionSQL        *query.Named
	AfterOldValSQL          *query.Named
	AfterAllOldValSQL       *query.Named
	AfterSingleOldValSQL    *query.Named
	CurrentRevSQL           *query.Named
	CompactRevSQL           *query.Named
	DeleteSQL               *query.Named
	CompactSQL              *query.Named
	UpdateCompactSQL        *query.Named
	PostCompactSQL          *query.Named
	FillSQL                 *query.Named
	InsertSQL               *query.Named
	InsertReturningSQL      *query.Named
	GetSizeSQL              *query.Named
	Retry                   ErrRetry
	InsertRetry             ErrRetry
	TxRetry                 ErrRetry
	TranslateErr            TranslateErr
	TranslateStartKeyFunc   SubstituteFunc
	ErrCode                 ErrCode
	FillRetryDuration       time.Duration
}

func configureConnectionPooling(connPoolConfig ConnectionPoolConfig, db *sql.DB, driverName string) {
	// behavior copied from database/sql - zero means defaultMaxIdleConns; negative means 0
	if connPoolConfig.MaxIdle < 0 {
		connPoolConfig.MaxIdle = 0
	} else if connPoolConfig.MaxIdle == 0 {
		connPoolConfig.MaxIdle = defaultMaxIdleConns
	}

	logrus.Infof(
		"Configuring %s database connection pooling: maxIdle=%d, maxOpen=%d, maxLifetime=%s, maxIdleTime=%s",
		driverName, connPoolConfig.MaxIdle, connPoolConfig.MaxOpen, connPoolConfig.MaxLifetime, connPoolConfig.MaxIdleTime)
	db.SetMaxIdleConns(connPoolConfig.MaxIdle)
	db.SetMaxOpenConns(connPoolConfig.MaxOpen)
	db.SetConnMaxLifetime(connPoolConfig.MaxLifetime)
	db.SetConnMaxIdleTime(connPoolConfig.MaxIdleTime)
}

func openAndTest(connector driver.Connector) (*sql.DB, error) {
	db := sql.OpenDB(connector)

	for i := 0; i < 3; i++ {
		if err := db.Ping(); err != nil {
			db.Close()
			return nil, err
		}
	}

	return db, nil
}

func OpenDB(ctx context.Context, wg *sync.WaitGroup, driverName string, connector driver.Connector, connPoolConfig ConnectionPoolConfig, opts query.Options, metricsRegisterer prometheus.Registerer) (*Generic, error) {
	var (
		db  *sql.DB
		err error
	)

	if opts.IntegerType == "" || opts.ParamCharacter == "" {
		return nil, errors.New("invalid driver-specific query options")
	}

	for range 300 {
		db, err = openAndTest(connector)
		if err == nil {
			break
		}

		logrus.Errorf("Failed to ping database connection: %v", err)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
	}

	if err != nil {
		return nil, err
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		<-ctx.Done()
		logrus.Infof("Closing database connections...")
		if err := db.Close(); err != nil {
			logrus.Errorf("Failed to close database: %v", err)
		}
	}()

	configureConnectionPooling(connPoolConfig, db, driverName)

	if metricsRegisterer != nil {
		metricsRegisterer.MustRegister(collectors.NewDBStatsCollector(db, "kine"))
	}

	insertWithOptsSQL := fmt.Sprintf(insertSQL, opts.ConflictPre, opts.IntegerType, opts.ConflictPost)
	return &Generic{
		DB: db,

		AllCurrentSQL:           query.New(fmt.Sprintf(allSQL, ""), opts, "AllCurrent"),
		AllCurrentValSQL:        query.New(fmt.Sprintf(allValSQL, ""), opts, "AllCurrentVal"),
		ListCurrentSQL:          query.New(fmt.Sprintf(listSQL, ""), opts, "ListCurrent"),
		ListCurrentValSQL:       query.New(fmt.Sprintf(listValSQL, ""), opts, "ListCurrentVal"),
		ListRevisionStartSQL:    query.New(fmt.Sprintf(getSQL, "AND id <= ?"), opts, "ListRevisionStart"),
		ListRevisionStartValSQL: query.New(fmt.Sprintf(getValSQL, "AND id <= ?"), opts, "ListRevisionStartVal"),
		GetRevisionAfterSQL:     query.New(fmt.Sprintf(listSQL, "AND id <= ?"), opts, "GetRevisionAfter"),
		GetRevisionAfterValSQL:  query.New(fmt.Sprintf(listValSQL, "AND id <= ?"), opts, "GetRevisionAfterVal"),
		CurrentRevSQL:           query.New(CurrentRevSQL, opts, "CurrentRev"),
		CompactRevSQL:           query.New(CompactRevSQL, opts, "CompactRev"),
		InsertSQL:               query.New(insertWithOptsSQL, opts, "Insert"),
		InsertReturningSQL:      query.New(insertWithOptsSQL+" RETURNING id", opts, "InsertReturning"),

		GetSingleSQL: query.New(fmt.Sprintf(`
			WITH
			ikv AS (%s),
			ckv AS (SELECT * FROM (%s) AS current_rev, (%s) AS compact_rev),
			mkv AS (SELECT id FROM kine WHERE id = (SELECT * FROM ikv) AND (deleted = 0 OR ?)),
			fkv AS (SELECT id FROM mkv UNION ALL SELECT NULL WHERE NOT EXISTS (SELECT * FROM mkv))
			SELECT ckv.*, %s FROM ckv, fkv LEFT JOIN kine AS k ON k.id = fkv.id`,
			fmt.Sprintf(EqualsNameSQL, ""), CurrentRevSQL, CompactRevSQL, Qualify("k", Columns)), opts, "GetSingle"),

		GetSingleValSQL: query.New(fmt.Sprintf(`
			WITH
			ikv AS (%s),
			ckv AS (SELECT * FROM (%s) AS current_rev, (%s) AS compact_rev),
			mkv AS (SELECT id FROM kine WHERE id = (SELECT * FROM ikv) AND (deleted = 0 OR ?)),
			fkv AS (SELECT id FROM mkv UNION ALL SELECT NULL WHERE NOT EXISTS (SELECT * FROM mkv))
			SELECT ckv.*, %s FROM ckv, fkv LEFT JOIN kine AS k ON k.id = fkv.id`,
			fmt.Sprintf(EqualsNameSQL, ""), CurrentRevSQL, CompactRevSQL, Qualify("k", WithVal)), opts, "GetSingleVal"),

		CountAllCurrentSQL: query.New(fmt.Sprintf(`
			SELECT (%s), COUNT(id)
			FROM kine
			INNER JOIN (%s) AS mkv USING (id)
			WHERE (deleted = 0 OR ?)`,
			CurrentRevSQL, fmt.Sprintf(AnyNameSQL, "")), opts, "CountAllCurrent"),

		CountCurrentSQL: query.New(fmt.Sprintf(`
			SELECT (%s), COUNT(id)
			FROM kine
			INNER JOIN (%s) AS mkv USING (id)
			WHERE (deleted = 0 OR ?)`,
			CurrentRevSQL, fmt.Sprintf(BetweenNameSQL, "")), opts, "CountCurrent"),

		CountAllRevisionSQL: query.New(fmt.Sprintf(`
			SELECT (%s), (%s), COUNT(id)
			FROM kine
			INNER JOIN (%s) AS mkv USING (id)
			WHERE (deleted = 0 OR ?)`,
			CurrentRevSQL, CompactRevSQL, fmt.Sprintf(AnyNameSQL, "WHERE id <= ?")), opts, "CountAllRevision"),

		CountRevisionSQL: query.New(fmt.Sprintf(`
			SELECT (%s), (%s), COUNT(id)
			FROM kine
			INNER JOIN (%s) AS mkv USING (id)
			WHERE (deleted = 0 OR ?)`,
			CurrentRevSQL, CompactRevSQL, fmt.Sprintf(BetweenNameSQL, "AND id <= ?")), opts, "CountRevision"),

		AfterOldValSQL: query.New(fmt.Sprintf(`
			WITH
			ckv AS (SELECT * FROM (%s) AS current_rev, (%s) AS compact_rev),
			mkv AS (SELECT id FROM kine WHERE name >= ? AND name < ? AND id > ?),
			fkv AS (SELECT id FROM mkv UNION ALL SELECT NULL WHERE NOT EXISTS (SELECT * FROM mkv))
			SELECT ckv.*, %s FROM ckv, fkv LEFT JOIN kine AS k ON k.id = fkv.id ORDER BY k.id ASC`,
			CurrentRevSQL, CompactRevSQL, Qualify("k", WithOldVal)), opts, "AfterOldVal"),

		AfterAllOldValSQL: query.New(fmt.Sprintf(`
			WITH
			ckv AS (SELECT * FROM (%s) AS current_rev, (%s) AS compact_rev),
			mkv AS (SELECT id FROM kine WHERE id > ?),
			fkv AS (SELECT id FROM mkv UNION ALL SELECT NULL WHERE NOT EXISTS (SELECT * FROM mkv))
			SELECT ckv.*, %s FROM ckv, fkv LEFT JOIN kine AS k ON k.id = fkv.id ORDER BY k.id ASC`,
			CurrentRevSQL, CompactRevSQL, Qualify("k", WithOldVal)), opts, "AfterAllOldVal"),

		AfterSingleOldValSQL: query.New(fmt.Sprintf(`
			WITH
			ckv AS (SELECT * FROM (%s) AS current_rev, (%s) AS compact_rev),
			mkv AS (SELECT id FROM kine WHERE name = ? AND id > ?),
			fkv AS (SELECT id FROM mkv UNION ALL SELECT NULL WHERE NOT EXISTS (SELECT * FROM mkv))
			SELECT ckv.*, %s FROM ckv, fkv LEFT JOIN kine AS k ON k.id = fkv.id ORDER BY k.id ASC`,
			CurrentRevSQL, CompactRevSQL, Qualify("k", WithOldVal)), opts, "AfterSingleOldVal"),

		DeleteSQL: query.New(`
			DELETE FROM kine
			WHERE id = ?`,
			opts, "Delete"),

		UpdateCompactSQL: query.New(`
			UPDATE kine
			SET prev_revision = ?
			WHERE name = 'compact_rev_key'`,
			opts, "UpdateCompact"),

		FillSQL: query.New(fmt.Sprintf(`
			INSERT %s INTO kine(id, name, created, deleted, create_revision, prev_revision, lease, value, old_value)
			VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?) %s`, opts.ConflictPre, opts.ConflictPost),
			opts, "Fill"),
	}, err
}

func (d *Generic) prepare(ctx context.Context, sql *query.Named) (*query.Stmt, error) {
	logrus.Tracef("PREPARE: %s", sql)
	conn, err := d.DB.Conn(ctx)
	if err != nil {
		return nil, err
	}
	stmt, err := conn.PrepareContext(ctx, sql.Query)
	if err != nil {
		return nil, err
	}
	return &query.Stmt{Named: sql, Conn: conn, Stmt: stmt}, nil
}

func (d *Generic) queryStatement(ctx context.Context, stmt *query.Stmt, args ...any) (result *sql.Rows, err error) {
	query := stmt.Fill(args)
	logrus.Tracef("QUERY PREPARED: %s", query)
	startTime := time.Now()
	defer func() {
		metrics.ObserveSQL(startTime, d.ErrCode(err), 0, query)
	}()
	return stmt.Stmt.QueryContext(ctx, args...)
}

func (d *Generic) query(ctx context.Context, sql *query.Named, args ...any) (result *sql.Rows, err error) {
	query := sql.Fill(args)
	logrus.Tracef("QUERY: %s", query)
	startTime := time.Now()
	defer func() {
		metrics.ObserveSQL(startTime, d.ErrCode(err), 0, query)
	}()
	return d.DB.QueryContext(ctx, sql.Query, args...)
}

func (d *Generic) queryRow(ctx context.Context, sql *query.Named, args ...any) (result *sql.Row) {
	query := sql.Fill(args)
	logrus.Tracef("QUERY ROW: %s", query)
	startTime := time.Now()
	defer func() {
		metrics.ObserveSQL(startTime, d.ErrCode(result.Err()), 0, query)
	}()
	return d.DB.QueryRowContext(ctx, sql.Query, args...)
}

func (d *Generic) execute(ctx context.Context, sql *query.Named, args ...any) (result sql.Result, err error) {
	retries := 0
	startTime := time.Now()
	query := sql.Fill(args)
	if d.LockWrites {
		d.Lock()
		defer d.Unlock()
	}

	defer func() {
		metrics.ObserveSQL(startTime, d.ErrCode(err), retries, query)
	}()

	wait := strategy.Backoff(backoff.Linear(100 * time.Millisecond))
	for ; retries < 20; retries++ {
		logrus.Tracef("EXEC (try=%d): %s", retries, query)
		result, err = d.DB.ExecContext(ctx, sql.Query, args...)
		if err != nil && d.Retry != nil && d.Retry(err) {
			wait(uint(retries))
			continue
		}
		return result, err
	}
	return result, err
}

func (d *Generic) GetCompactRevision(ctx context.Context) (int64, error) {
	var id int64
	row := d.queryRow(ctx, d.CompactRevSQL)
	err := row.Scan(&id)
	if err == sql.ErrNoRows {
		return 0, nil
	}
	return id, err
}

func (d *Generic) SetCompactRevision(ctx context.Context, revision int64) error {
	logrus.Tracef("SETCOMPACTREVISION %v", revision)
	result, err := d.execute(ctx, d.UpdateCompactSQL, revision)
	if err != nil {
		return err
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rows == 0 {
		return errors.New("compact revision update affected no rows")
	}
	return nil
}

func (d *Generic) Compact(ctx context.Context, from, to int64) (int64, error) {
	logrus.Tracef("COMPACT %v => %v", from, to)
	res, err := d.execute(ctx, d.CompactSQL, from, to, from, to-1)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (d *Generic) PostCompact(ctx context.Context) error {
	logrus.Trace("POSTCOMPACT")
	if d.PostCompactSQL != nil {
		_, err := d.execute(ctx, d.PostCompactSQL)
		return err
	}
	return nil
}

func (d *Generic) DeleteRevision(ctx context.Context, revision int64) error {
	logrus.Tracef("DELETEREVISION %v", revision)
	_, err := d.execute(ctx, d.DeleteSQL, revision)
	return err
}

func (d *Generic) ListCurrent(ctx context.Context, key, end string, limit int64, includeDeleted, keysOnly bool) (*sql.Rows, error) {
	var sql *query.Named
	if key == "" {
		if keysOnly {
			sql = d.AllCurrentSQL
		} else {
			sql = d.AllCurrentValSQL
		}
		return d.query(ctx, sql, includeDeleted)
	} else if end == "" {
		if keysOnly {
			sql = d.GetSingleSQL
		} else {
			sql = d.GetSingleValSQL
		}
		return d.query(ctx, sql, key, includeDeleted)
	}
	if keysOnly {
		sql = d.ListCurrentSQL
	} else {
		sql = d.ListCurrentValSQL
	}
	sql = sql.WithLimit(limit)
	return d.query(ctx, sql, key, end, includeDeleted)
}

func (d *Generic) List(ctx context.Context, key, end string, limit, revision int64, includeDeleted, keysOnly bool) (*sql.Rows, error) {
	var sql *query.Named
	if end == "" {
		if keysOnly {
			sql = d.ListRevisionStartSQL
		} else {
			sql = d.ListRevisionStartValSQL
		}
		sql = sql.WithLimit(limit)
		return d.query(ctx, sql, key, revision, includeDeleted)
	}
	if keysOnly {
		sql = d.GetRevisionAfterSQL
	} else {
		sql = d.GetRevisionAfterValSQL
	}
	sql = sql.WithLimit(limit)
	return d.query(ctx, sql, key, end, revision, includeDeleted)
}

func (d *Generic) CountCurrent(ctx context.Context, key, end string) (int64, int64, error) {
	var (
		rev sql.NullInt64
		id  int64
	)

	var row *sql.Row
	if key != "" {
		row = d.queryRow(ctx, d.CountCurrentSQL, key, end, false)
	} else {
		row = d.queryRow(ctx, d.CountAllCurrentSQL, false)
	}

	err := row.Scan(&rev, &id)
	return rev.Int64, id, err
}

func (d *Generic) Count(ctx context.Context, key, end string, revision int64) (int64, int64, int64, error) {
	var (
		rev     sql.NullInt64
		compact sql.NullInt64
		id      int64
	)

	var row *sql.Row
	if key != "" {
		row = d.queryRow(ctx, d.CountRevisionSQL, key, end, revision, false)
	} else {
		row = d.queryRow(ctx, d.CountAllRevisionSQL, revision, false)
	}
	err := row.Scan(&rev, &compact, &id)
	return rev.Int64, compact.Int64, id, err
}

func (d *Generic) CurrentRevision(ctx context.Context) (int64, error) {
	var id int64
	row := d.queryRow(ctx, d.CurrentRevSQL)
	err := row.Scan(&id)
	if err == sql.ErrNoRows {
		return 0, nil
	}
	return id, err
}

func (d *Generic) After(ctx context.Context, key, end string, rev, limit int64) (*sql.Rows, error) {
	var sql *query.Named
	if key == "" {
		sql = d.AfterAllOldValSQL
		if limit > 0 {
			sql = sql.Appendf("LIMIT %d", limit)
		}
		return d.query(ctx, sql, rev)
	}
	if end == "" {
		sql = d.AfterSingleOldValSQL
		if limit > 0 {
			sql = sql.Appendf("LIMIT %d", limit)
		}
		return d.query(ctx, sql, key, rev)
	}
	sql = d.AfterOldValSQL
	if limit > 0 {
		sql = sql.Appendf("LIMIT %d", limit)
	}
	return d.query(ctx, sql, key, end, rev)
}

func (d *Generic) PrepareAfter(ctx context.Context, limit int64) (*query.Stmt, error) {
	sql := d.AfterAllOldValSQL
	if limit > 0 {
		sql = sql.Appendf("LIMIT %d", limit)
	}
	return d.prepare(ctx, sql)
}

func (d *Generic) QueryAfter(ctx context.Context, stmt *query.Stmt, rev int64) (*sql.Rows, error) {
	return d.queryStatement(ctx, stmt, rev)
}

func (d *Generic) Fill(ctx context.Context, revision int64) error {
	_, err := d.execute(ctx, d.FillSQL, revision, fmt.Sprintf("gap-%d", revision), 0, 1, 0, 0, 0, nil, nil)
	return err
}

func (d *Generic) IsFill(key string) bool {
	return strings.HasPrefix(key, "gap-")
}

// IsTxRetry returns true if the driver indicates that err is transient, and that the
// transaction that returned it should be restarted from the beginning.
func (d *Generic) IsTxRetry(err error) bool {
	return d.TxRetry != nil && d.TxRetry(err)
}

func (d *Generic) Insert(ctx context.Context, key string, created, deleted bool, previousRevision, ttl int64, value []byte) (int64, error) {
	wait := strategy.Backoff(backoff.Linear(100 * time.Millisecond))
	var id int64
	var err error
	for i := range uint(20) {
		tx, terr := d.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if terr != nil {
			return 0, terr
		}
		id, err = tx.Insert(ctx, key, created, deleted, previousRevision, ttl, value)
		if err == nil {
			if err := tx.Commit(); err != nil {
				return 0, err
			}
			return id, nil
		}
		// A gap fill can claim the reserved id. PostgreSQL aborts the losing
		// transaction, so retry only after a successful rollback.
		if rerr := tx.Rollback(); rerr != nil {
			return 0, errors.Join(err, rerr)
		}
		if !d.isInsertRetry(err) {
			return 0, err
		}
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		logrus.Debugf("Retrying insert for key %s: %v", key, err)
		wait(i)
	}
	return id, err
}

func (d *Generic) GetSize(ctx context.Context) (int64, error) {
	if d.GetSizeSQL == nil {
		return 0, errors.New("driver does not support size reporting")
	}
	var size sql.NullInt64
	row := d.queryRow(ctx, d.GetSizeSQL)
	if err := row.Scan(&size); err != nil {
		return 0, err
	}
	if !size.Valid {
		return 0, errors.New("size query returned null; table statistics may not be available yet")
	}
	return size.Int64, nil
}

func (d *Generic) FillRetryDelay(ctx context.Context) {
	time.Sleep(d.FillRetryDuration)
}

func (d *Generic) TranslateStartKey(startKey string) string {
	if d.TranslateStartKeyFunc != nil {
		return d.TranslateStartKeyFunc(startKey)
	}
	return startKey
}

// Qualify prefixes every column in cols with a table alias, so that the columns
// can be selected from a join without depending on unqualified name resolution.
func Qualify(prefix, cols string) string {
	c := strings.Split(cols, ", ")
	for i := range c {
		c[i] = prefix + "." + c[i]
	}
	return strings.Join(c, ", ")
}

// Nulls makes a list of nulls equal to a list of columns.
func Nulls(cols string) string {
	c := strings.Split(cols, ", ")
	for i := range c {
		c[i] = "NULL"
	}
	return strings.Join(c, ", ")
}

func (d *Generic) isInsertRetry(err error) bool {
	return d.InsertRetry != nil && d.InsertRetry(err)
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
