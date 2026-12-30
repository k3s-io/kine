// Package fakedb is an in-memory kine table behind database/sql. Tests of the
// poll loop use it as their Dialect: rows are committed, withheld and removed
// by the test, so that the order in which rows become visible is under its control.
package fakedb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/k3s-io/kine/pkg/query"
	"github.com/k3s-io/kine/pkg/server"
)

const fillPrefix = "gap-"

// ErrTaken is what Fill returns for a revision that already has a row, on
// drivers that report it as an error.
var ErrTaken = errors.New("duplicate key")

// ErrBroken is the error of a read cut short by BrokenAfter.
var ErrBroken = errors.New("connection lost")

// DB is a kine table. Methods of server.Dialect that the poll loop and the
// watch do not call are left to the embedded nil interface.
type DB struct {
	server.Dialect

	// QueryDelay is how long each query of the log takes. The result is the
	// state of the table when the query started.
	QueryDelay time.Duration
	// FillFunc replaces the default Fill, which inserts a fill unless the
	// revision is taken.
	FillFunc func(ctx context.Context, revision int64) error
	// FailFunc is asked before CurrentRevision and GetCompactRevision answer;
	// an error it returns for the name of the method is their answer.
	FailFunc func(method string) error
	// BrokenAfter, when above zero, ends every read of the log after that
	// many rows with ErrBroken, as a connection lost on the way would.
	BrokenAfter int

	mu      sync.Mutex
	rows    map[int64]string
	compact int64
	fills   []int64
	queries []int64
	txs     int
	current func(int64) int64
	sqlDB   *sql.DB
}

// New returns an empty table that is closed when the test ends.
func New(t interface{ Cleanup(func()) }) *DB {
	d := &DB{rows: map[int64]string{}}
	d.sqlDB = sql.OpenDB(connector{d})
	t.Cleanup(func() { d.sqlDB.Close() })
	return d
}

// Put commits rows of the key "/key-<revision>".
func (d *DB) Put(revisions ...int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, rev := range revisions {
		d.rows[rev] = Key(rev)
	}
}

// PutRange commits the rows from first to last.
func (d *DB) PutRange(first, last int64) {
	for rev := first; rev <= last; rev++ {
		d.Put(rev)
	}
}

// Key is the key of the row that Put commits at a revision.
func Key(revision int64) string {
	return fmt.Sprintf("/key-%d", revision)
}

// Insert commits a row at the revision after the highest one and returns it,
// as an Append through the log does.
func (d *DB) Insert(_ context.Context, key string, _, _ bool, _, _ int64, _ []byte) (int64, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	rev := d.maxLocked() + 1
	d.rows[rev] = key
	return rev, nil
}

// InsertFill commits a fill unless the revision is taken.
func (d *DB) InsertFill(revision int64) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.rows[revision]; ok {
		return ErrTaken
	}
	d.rows[revision] = fmt.Sprintf("%s%d", fillPrefix, revision)
	return nil
}

// CompactTo sets the compact revision and removes the given rows.
func (d *DB) CompactTo(revision int64, removed ...int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.compact = revision
	for _, rev := range removed {
		delete(d.rows, rev)
	}
}

// Remove deletes rows without moving the compact revision, as a database
// restored from an older copy would lose them.
func (d *DB) Remove(revisions ...int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, rev := range revisions {
		delete(d.rows, rev)
	}
}

// Fills lists the revisions Fill was called for, in order.
func (d *DB) Fills() []int64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.fills)
}

// Queries lists the revisions the log was queried after, in order.
func (d *DB) Queries() []int64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.queries)
}

// AnswerCurrentRevision makes CurrentRevision return what answer returns for
// the highest revision of the table.
func (d *DB) AnswerCurrentRevision(answer func(highest int64) int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.current = answer
}

func (d *DB) CurrentRevision(context.Context) (int64, error) {
	if err := d.fail("CurrentRevision"); err != nil {
		return 0, err
	}
	d.mu.Lock()
	highest, answer := d.maxLocked(), d.current
	d.mu.Unlock()
	if answer != nil {
		return answer(highest), nil
	}
	return highest, nil
}

// Transactions returns how many transactions were asked for; each attempt to
// compact asks for one.
func (d *DB) Transactions() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.txs
}

func (d *DB) fail(method string) error {
	if d.FailFunc == nil {
		return nil
	}
	return d.FailFunc(method)
}

// BeginTx returns a transaction that can move the compact revision. It removes
// no rows: every row of this table has a key of its own.
func (d *DB) BeginTx(context.Context, *sql.TxOptions) (server.Transaction, error) {
	d.mu.Lock()
	d.txs++
	d.mu.Unlock()
	return tx{d: d}, nil
}

// tx applies its changes at once. Methods compaction does not call are left
// to the embedded nil interface.
type tx struct {
	server.Transaction
	d *DB
}

func (t tx) Commit() error   { return nil }
func (t tx) MustCommit()     {}
func (t tx) Rollback() error { return nil }
func (t tx) MustRollback()   {}

func (t tx) CurrentRevision(context.Context) (int64, error) {
	t.d.mu.Lock()
	defer t.d.mu.Unlock()
	return t.d.maxLocked(), nil
}

func (t tx) GetCompactRevision(ctx context.Context) (int64, error) {
	return t.d.GetCompactRevision(ctx)
}

func (t tx) SetCompactRevision(_ context.Context, revision int64) error {
	t.d.CompactTo(revision)
	return nil
}

func (t tx) Compact(context.Context, int64, int64) (int64, error) { return 0, nil }

func (d *DB) IsTxRetry(error) bool { return false }

func (d *DB) PostCompact(context.Context) error { return nil }

func (d *DB) GetCompactRevision(context.Context) (int64, error) {
	if err := d.fail("GetCompactRevision"); err != nil {
		return 0, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.compact, nil
}

func (d *DB) PrepareAfter(context.Context, int64) (*query.Stmt, error) {
	return &query.Stmt{}, nil
}

func (d *DB) QueryAfter(ctx context.Context, _ *query.Stmt, revision int64) (*sql.Rows, error) {
	d.mu.Lock()
	d.queries = append(d.queries, revision)
	d.mu.Unlock()
	return d.sqlDB.QueryContext(ctx, "after", revision)
}

// After serves the catch-up of a watch. A query by key is the lookup of the
// compact revision row made at start, which always finds its single row.
func (d *DB) After(ctx context.Context, key, _ string, revision, _ int64) (*sql.Rows, error) {
	if key != "" {
		return d.sqlDB.QueryContext(ctx, "key", key)
	}
	return d.sqlDB.QueryContext(ctx, "after", revision)
}

func (d *DB) Fill(ctx context.Context, revision int64) error {
	d.mu.Lock()
	d.fills = append(d.fills, revision)
	d.mu.Unlock()
	if d.FillFunc != nil {
		return d.FillFunc(ctx, revision)
	}
	if err := d.InsertFill(revision); err != nil && !errors.Is(err, ErrTaken) {
		return err
	}
	return nil
}

func (d *DB) IsFill(key string) bool {
	return strings.HasPrefix(key, fillPrefix)
}

func (d *DB) FillRetryDelay(context.Context) {}

func (d *DB) maxLocked() int64 {
	var highest int64
	for rev := range d.rows {
		highest = max(highest, rev)
	}
	return highest
}

// snapshot returns the rows after a revision as the columns the log scans:
// current revision, compact revision, id, name, created, deleted, create
// revision, previous revision, lease, value, old value.
func (d *DB) snapshot(after int64) [][]driver.Value {
	d.mu.Lock()
	defer d.mu.Unlock()
	var revs []int64
	for rev := range d.rows {
		if rev > after {
			revs = append(revs, rev)
		}
	}
	slices.Sort(revs)
	current := d.maxLocked()
	result := make([][]driver.Value, 0, len(revs))
	for _, rev := range revs {
		name := d.rows[rev]
		result = append(result, []driver.Value{current, d.compact, rev, name, true, d.IsFill(name), rev, int64(0), int64(0), []byte("value"), []byte(nil)})
	}
	return result
}

type connector struct{ d *DB }

func (c connector) Connect(context.Context) (driver.Conn, error) { return conn(c), nil }
func (c connector) Driver() driver.Driver                        { return nil }

type conn struct{ d *DB }

func (c conn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not implemented") }
func (c conn) Close() error                        { return nil }
func (c conn) Begin() (driver.Tx, error)           { return nil, errors.New("not implemented") }

func (c conn) QueryContext(ctx context.Context, name string, args []driver.NamedValue) (driver.Rows, error) {
	if name == "key" {
		return &rows{values: [][]driver.Value{{int64(1), int64(0), int64(1), args[0].Value, true, false, int64(1), int64(0), int64(0), []byte(nil), []byte(nil)}}}, nil
	}
	after, ok := args[0].Value.(int64)
	if !ok {
		return nil, errors.New("revision is not an integer")
	}
	result := &rows{values: c.d.snapshot(after), brokenAfter: c.d.BrokenAfter}
	if c.d.QueryDelay > 0 {
		select {
		case <-time.After(c.d.QueryDelay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return result, nil
}

type rows struct {
	values      [][]driver.Value
	next        int
	brokenAfter int
}

func (r *rows) Columns() []string { return make([]string, 11) }
func (r *rows) Close() error      { return nil }

func (r *rows) Next(dest []driver.Value) error {
	if r.brokenAfter > 0 && r.next >= r.brokenAfter {
		return ErrBroken
	}
	if r.next >= len(r.values) {
		return io.EOF
	}
	copy(dest, r.values[r.next])
	r.next++
	return nil
}
