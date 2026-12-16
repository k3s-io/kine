package sqlite_test

import (
	"context"
	"database/sql"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/drivers/generic"
	"github.com/k3s-io/kine/pkg/drivers/sqlite"
	"github.com/k3s-io/kine/pkg/logstructured"
	"github.com/k3s-io/kine/pkg/logstructured/sqllog"
	"github.com/k3s-io/kine/pkg/query"
	"github.com/k3s-io/kine/pkg/server"
)

// heldPollDialect makes the poll loop's query wait until release is closed,
// so that every row written meanwhile reaches the poll loop in one batch.
type heldPollDialect struct {
	server.Dialect
	release chan struct{}
}

func (d *heldPollDialect) QueryAfter(ctx context.Context, stmt *query.Stmt, rev int64) (*sql.Rows, error) {
	select {
	case <-d.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return d.Dialect.QueryAfter(ctx, stmt, rev)
}

// newTestBackend opens a SQLite database and returns a backend that uses it
// through wrap(dialect), plus the unwrapped dialect. A row written with the
// dialect's Insert bypasses the backend, as a row from another kine server
// sharing a PostgreSQL or MySQL database would. Every SQL driver uses the
// same poll loop.
func newTestBackend(t *testing.T, wrap func(server.Dialect) server.Dialect) (*generic.Generic, server.Backend) {
	ctx := t.Context()
	cfg := &drivers.Config{
		DataSourceName:   filepath.Join(t.TempDir(), "state.db") + "?" + sqlite.DefaultParams,
		PollInterval:     10 * time.Millisecond,
		PollBatchSize:    500,
		CompactBatchSize: 1000,
	}
	var wg sync.WaitGroup
	t.Cleanup(wg.Wait)
	_, d, err := sqlite.NewVariant(ctx, &wg, "sqlite3", cfg)
	if err != nil {
		t.Fatal(err)
	}
	l := sqllog.New(wrap(d), &wg, cfg)
	if err := l.Start(ctx); err != nil {
		t.Fatal(err)
	}
	return d, logstructured.New(l)
}

// TestPollAdvancesCurrentRev checks that currentRev reaches the last row of a
// poll batch that also holds this server's own write. That write raises
// currentRev before the poll loop reads the batch.
func TestPollAdvancesCurrentRev(t *testing.T) {
	ctx := t.Context()
	held := &heldPollDialect{release: make(chan struct{})}
	d, b := newTestBackend(t, func(d server.Dialect) server.Dialect {
		held.Dialect = d
		return held
	})
	wr := b.Watch(ctx, 0)
	if _, err := b.Create(ctx, "/own", []byte("x"), 0); err != nil {
		t.Fatal(err)
	}
	peer, err := d.Insert(ctx, "/peer", true, false, 0, 0, []byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	close(held.release)
	timeout := time.After(5 * time.Second)
	for {
		select {
		case batch, ok := <-wr.Eventc:
			if !ok {
				t.Fatalf("watch closed before it saw revision %d", peer)
			}
			for _, e := range batch.Events {
				if e.KV.ModRevision == peer {
					if rev, _ := b.CurrentRevision(ctx); rev != peer {
						t.Fatalf("CurrentRevision is %d after the watch saw revision %d", rev, peer)
					}
					return
				}
			}
		case <-timeout:
			t.Fatalf("watch never saw revision %d", peer)
		}
	}
}

// TestWatchReportsDatabaseRevision checks that a watch from revision 0 reports
// the database's current revision when another server wrote the newest row.
func TestWatchReportsDatabaseRevision(t *testing.T) {
	ctx := t.Context()
	d, b := newTestBackend(t, func(d server.Dialect) server.Dialect { return d })
	if _, err := b.Create(ctx, "/own", []byte("x"), 0); err != nil {
		t.Fatal(err)
	}
	peer, err := d.Insert(ctx, "/peer", true, false, 0, 0, []byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	if wr := b.Watch(ctx, 0); wr.CurrentRevision != peer {
		t.Fatalf("watch reports current revision %d, want %d", wr.CurrentRevision, peer)
	}
}
