package sqllog

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/k3s-io/kine/pkg/server"
)

// heldInsertDialect holds each Insert until the test sends it a revision.
type heldInsertDialect struct {
	server.Dialect
	entered chan struct{}
	release chan int64
}

func (d *heldInsertDialect) Insert(context.Context, string, bool, bool, int64, int64, []byte) (int64, error) {
	d.entered <- struct{}{}
	return <-d.release, nil
}

// TestAppendConcurrentCurrentRev checks that currentRev ends at the higher
// revision whichever of two concurrent Appends finishes first.
func TestAppendConcurrentCurrentRev(t *testing.T) {
	for _, order := range [][]int64{{2, 3}, {3, 2}} {
		d := &heldInsertDialect{entered: make(chan struct{}), release: make(chan int64)}
		s := &SQLLog{d: d}
		s.currentRev.Store(1)

		done := make(chan error)
		appendEvent := func() {
			_, err := s.Append(t.Context(), &server.Event{})
			done <- err
		}
		go appendEvent()
		<-d.entered
		go appendEvent()
		<-d.entered

		for _, rev := range order {
			d.release <- rev
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		if rev := s.currentRev.Load(); rev != 3 {
			t.Errorf("finish order %v: currentRev is %d, want 3", order, rev)
		}
	}
}

// TestRowsToEventsRowsErr checks that a driver error after Next stops is
// returned. Next is false for that failure and for a normal end of rows.
func TestRowsToEventsRowsErr(t *testing.T) {
	readErr := errors.New("read failed")
	db := sql.OpenDB(&rowsErrDB{err: readErr})
	t.Cleanup(func() { _ = db.Close() })

	rows, err := db.QueryContext(t.Context(), "list", true, false)
	if err != nil {
		t.Fatal(err)
	}
	batch, _, err := RowsToEvents(rows, true, false)
	if !errors.Is(err, readErr) {
		t.Fatalf("RowsToEvents error = %v, want %v", err, readErr)
	}
	if len(batch.Events) != 1 {
		t.Fatalf("events = %d, want the row scanned before the read failed", len(batch.Events))
	}
}

func BenchmarkRowsToEvents(b *testing.B) {
	tests := []struct {
		name string
		val  bool
		prev bool
	}{
		{"keys", false, false},
		{"list", true, false},
		{"watch", true, true},
	}

	for _, i := range []int{1, 100, 1000} {
		db := newDummyDB(b, i)
		for _, tt := range tests {
			b.Run(fmt.Sprintf("%s/%d", tt.name, i), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					rows, err := db.Query(tt.name, tt.val, tt.prev)
					if err != nil {
						b.Fatal(err)
					}
					batch, _, err := RowsToEvents(rows, tt.val, tt.prev)
					if err != nil || len(batch.Events) != i {
						b.Fatal(err, len(batch.Events))
					}
				}
			})
		}
	}
}

func newDummyDB(b *testing.B, count int) *sql.DB {
	rows := make([][]any, count)
	for i := range rows {
		dest := make([]any, 11)
		dest[0] = 100000
		dest[1] = 0
		dest[2] = 10000 + i + 1
		dest[3] = fmt.Sprintf("/registry/pods/default/pod-%d", i+1)
		dest[4] = false
		dest[5] = false
		dest[6] = i + 1
		dest[7] = i + 1
		dest[8] = 0
		dest[9] = []byte("current")
		dest[10] = []byte("previous")
		rows[i] = dest
	}
	return sql.OpenDB(&dummyDB{b: b, rows: rows})
}

type dummyDB struct {
	b     *testing.B
	rows  [][]any
	scans int
	val   bool
	prev  bool
}

func (d *dummyDB) Connect(_ context.Context) (driver.Conn, error) {
	return d, nil
}

func (d *dummyDB) Driver() driver.Driver {
	return d
}

func (d *dummyDB) Open(_ string) (driver.Conn, error) {
	return d, nil
}

func (d *dummyDB) Prepare(_ string) (driver.Stmt, error) {
	return d, nil
}

func (d *dummyDB) Close() error {
	return nil
}

func (d *dummyDB) Begin() (driver.Tx, error) {
	return nil, errors.New("not implemented")
}

func (d *dummyDB) NumInput() int {
	return -1
}

func (d *dummyDB) Exec(args []driver.Value) (driver.Result, error) {
	return nil, errors.New("not implemented")
}

func (d *dummyDB) Query(args []driver.Value) (driver.Rows, error) {
	d.scans = 0
	var ok bool
	if d.val, ok = args[0].(bool); !ok {
		return nil, errors.New("arg not bool")
	}
	if d.prev, ok = args[1].(bool); !ok {
		return nil, errors.New("arg not bool")
	}
	return d, nil
}

func (d *dummyDB) Columns() []string {
	cols := 9
	if d.val {
		cols++
		if d.prev {
			cols++
		}
	}
	return make([]string, cols)
}

func (d *dummyDB) Next(dest []driver.Value) error {
	if d.scans >= len(d.rows) {
		return io.EOF
	}
	for i := range len(dest) {
		dest[i] = d.rows[d.scans][i]
	}
	d.scans++
	return nil
}

// rowsErrDB returns one list row, then a driver error from Next.
type rowsErrDB struct {
	err   error
	scans int
}

func (d *rowsErrDB) Connect(context.Context) (driver.Conn, error) { return d, nil }
func (d *rowsErrDB) Driver() driver.Driver                        { return d }
func (d *rowsErrDB) Open(string) (driver.Conn, error)             { return d, nil }
func (d *rowsErrDB) Prepare(string) (driver.Stmt, error)          { return d, nil }
func (d *rowsErrDB) Close() error                                 { return nil }
func (d *rowsErrDB) Begin() (driver.Tx, error)                    { return nil, errors.New("not implemented") }
func (d *rowsErrDB) NumInput() int                                { return -1 }
func (d *rowsErrDB) Exec([]driver.Value) (driver.Result, error) {
	return nil, errors.New("not implemented")
}

func (d *rowsErrDB) Query([]driver.Value) (driver.Rows, error) {
	d.scans = 0
	return d, nil
}

func (d *rowsErrDB) Columns() []string { return make([]string, 10) }

func (d *rowsErrDB) Next(dest []driver.Value) error {
	if d.scans > 0 {
		return d.err
	}
	row := []any{int64(3), int64(1), int64(2), "/registry/x", false, false, int64(2), int64(1), int64(0), []byte("v")}
	for i := range dest {
		dest[i] = row[i]
	}
	d.scans++
	return nil
}
