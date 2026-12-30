package conformance

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	_ "github.com/jackc/pgx/v5/stdlib"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

// The tests of this file are about kine alone: two kine servers on one
// PostgreSQL and a session that holds a row of the log back. They are skipped
// on the other targets.

const insertRow = "INSERT INTO kine(%s name, created, deleted, create_revision, prev_revision, lease, value, old_value) VALUES (%s $1, 1, 0, 0, 0, 0, 'held', NULL) RETURNING id"

// orderStand is two kine servers on one database and a session of its own in it.
type orderStand struct {
	a, b *clientv3.Client
	db   *sql.DB
}

func newOrderStand(t *testing.T) orderStand {
	t.Helper()
	if currentTarget(t) != targetKinePostgres {
		t.Skipf("needs two kine servers on one PostgreSQL: %s=%s", targetEnv, targetKinePostgres)
	}
	backend := postgresEndpoint(t)
	stand := orderStand{a: kineClient(t, backend), b: kineClient(t, backend)}
	db, err := sql.Open("pgx", backend)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	stand.db = db
	return stand
}

func kineClient(t *testing.T, backend string) *clientv3.Client {
	t.Helper()
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   startKine(t, backend),
		DialTimeout: requestTimeout,
		Logger:      zap.NewNop(),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	if _, err := client.Get(requestContext(t), "/conformance/ready"); err != nil {
		t.Fatalf("kine is not ready: %v", err)
	}
	return client
}

// watchPrefix opens a watch, with opts if any, and returns once the server has
// created it.
func watchPrefix(t *testing.T, c *clientv3.Client, prefix string, opts ...clientv3.OpOption) *watchEvents {
	t.Helper()
	watch := c.Watch(t.Context(), prefix, append(opts, clientv3.WithPrefix(), clientv3.WithCreatedNotify())...)
	select {
	case resp := <-watch:
		if !resp.Created {
			t.Fatalf("first watch response is not the creation: %+v", resp)
		}
	case <-time.After(requestTimeout):
		t.Fatal("watch was not created in time")
	}
	return &watchEvents{watch: watch}
}

// wantNoEvent fails when the watch delivers anything within d.
func (w *watchEvents) wantNoEvent(t *testing.T, d time.Duration, why string) {
	t.Helper()
	select {
	case resp := <-w.watch:
		for _, event := range resp.Events {
			t.Errorf("%s: got the event of %s at revision %d", why, event.Kv.Key, event.Kv.ModRevision)
		}
		w.pending = append(w.pending, resp.Events...)
	case <-time.After(d):
	}
}

// wantHeldThenAfter reads the two events of a held insert and of the write
// made after it, in the order of their revisions, and nothing else.
func (w *watchEvents) wantHeldThenAfter(t *testing.T, held int64, committed time.Time) {
	t.Helper()
	first := w.next(t, requestTimeout)
	second := w.next(t, requestTimeout)
	if first.Kv.ModRevision != held || second.Kv.ModRevision != held+1 {
		t.Errorf("events at revisions %d, %d; want %d, %d", first.Kv.ModRevision, second.Kv.ModRevision, held, held+1)
	}
	if time.Now().Before(committed) {
		t.Error("the events arrived before the held insert was committed")
	}
	w.wantNoEvent(t, time.Second, "each event has to come once")
}

// holdInsert inserts a row of the log in a transaction and leaves it open.
func holdInsert(t *testing.T, db *sql.DB, key string) (int64, *sql.Tx) {
	t.Helper()
	tx, err := db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	var id int64
	if err := tx.QueryRowContext(t.Context(), fmt.Sprintf(insertRow, "", ""), key).Scan(&id); err != nil {
		t.Fatalf("held insert: %v", err)
	}
	return id, tx
}

// putAfterHeldInsert holds an insert open for the given time, writes a key
// through the first server meanwhile and checks both servers: nothing while
// the insert is open, then both events in order, each once.
func putAfterHeldInsert(t *testing.T, held time.Duration, watched func(orderStand) []*clientv3.Client) {
	stand := newOrderStand(t)
	var watches []*watchEvents
	for _, c := range watched(stand) {
		watches = append(watches, watchPrefix(t, c, "/order/"))
	}

	id, tx := holdInsert(t, stand.db, "/order/held")
	opened := time.Now()
	if rev := put(t, stand.a, "/order/after", "v"); rev != id+1 {
		t.Fatalf("the write after the held insert got revision %d, want %d", rev, id+1)
	}
	for _, w := range watches {
		w.wantNoEvent(t, time.Until(opened.Add(held))/time.Duration(len(watches)), "the insert of a lower revision is still open")
	}
	time.Sleep(time.Until(opened.Add(held)))
	committed := time.Now()
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	for _, w := range watches {
		w.wantHeldThenAfter(t, id, committed)
	}
}

// TestHeldInsertBlocksLaterEvents: an insert is held open for 3 seconds on
// PostgreSQL. The event written after it arrives only after the commit, both in order.
func TestHeldInsertBlocksLaterEvents(t *testing.T) {
	putAfterHeldInsert(t, 3*time.Second, func(s orderStand) []*clientv3.Client {
		return []*clientv3.Client{s.a}
	})
}

// TestHeldInsertLongerThanFillDeadline: an insert is held open for 8 seconds,
// longer than several Fill deadlines. Both events arrive after the commit, each
// once, at the watchers of both kine servers.
func TestHeldInsertLongerThanFillDeadline(t *testing.T) {
	putAfterHeldInsert(t, 8*time.Second, func(s orderStand) []*clientv3.Client {
		return []*clientv3.Client{s.a, s.b}
	})
}

// TestWatchFromRevisionOpenedOnHeldInsert: an insert is held open on
// PostgreSQL and a key is written after it. A watch is then opened through the
// other kine server from the revision of the held row. It gets nothing while
// the insert is open, and after the commit the event of the held row and then
// the later one, each once.
func TestWatchFromRevisionOpenedOnHeldInsert(t *testing.T) {
	stand := newOrderStand(t)
	id, tx := holdInsert(t, stand.db, "/order/held")
	if rev := put(t, stand.a, "/order/after", "v"); rev != id+1 {
		t.Fatalf("the write after the held insert got revision %d, want %d", rev, id+1)
	}

	watch := watchPrefix(t, stand.b, "/order/", clientv3.WithRev(id))
	watch.wantNoEvent(t, 3*time.Second, "the insert of the start revision is still open")
	committed := time.Now()
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	watch.wantHeldThenAfter(t, id, committed)
}

// TestTakenNumberGetsFiller: a revision is taken from the sequence and has no
// row. The event after it arrives at once and the late insert is refused.
func TestTakenNumberGetsFiller(t *testing.T) {
	stand := newOrderStand(t)
	watch := watchPrefix(t, stand.a, "/order/")

	var taken int64
	if err := stand.db.QueryRowContext(t.Context(), "SELECT nextval(pg_get_serial_sequence('kine', 'id'))").Scan(&taken); err != nil {
		t.Fatal(err)
	}
	rev := put(t, stand.a, "/order/after", "v")
	if rev != taken+1 {
		t.Fatalf("the write after the taken number got revision %d, want %d", rev, taken+1)
	}
	// One poll interval to see the gap, the delay before the fill, the fill.
	if event := watch.next(t, 5*time.Second); event.Kv.ModRevision != rev {
		t.Errorf("event at revision %d, want %d", event.Kv.ModRevision, rev)
	}

	ctx, cancel := context.WithTimeout(t.Context(), requestTimeout)
	defer cancel()
	_, err := stand.db.ExecContext(ctx, fmt.Sprintf(insertRow, "id,", fmt.Sprintf("%d,", taken)), "/order/late")
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
		t.Errorf("the late insert at revision %d returned %v, want a unique violation: the fill holds the number", taken, err)
	}
	watch.wantNoEvent(t, time.Second, "the late insert must not appear below a revision already sent")
}
