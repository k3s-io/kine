package conformance

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
	"go.uber.org/zap"
	"google.golang.org/grpc"
)

// The tests of this file are about kine alone: a mutex taken through two
// kine servers on one PostgreSQL while a row of the log commits late. They
// are skipped on the other targets.

const (
	// orderLockPrefix is the name of the mutex: the recipe puts the keys of
	// the sessions under it, after a slash.
	orderLockPrefix = "/order/lock"
	// holdLock is the advisory lock a held row waits for.
	holdLock = 4242
)

// lockStand is two kine servers on one database. The second one talks to
// the database through a link that can be made slow, and its client can be
// stopped before the read of the queue of a mutex.
type lockStand struct {
	a, b *clientv3.Client
	db   *sql.DB
	link *slowLink
	gate *rangeGate
}

func newLockStand(t *testing.T) lockStand {
	t.Helper()
	if currentTarget(t) != targetKinePostgres {
		t.Skipf("needs two kine servers on one PostgreSQL: %s=%s", targetEnv, targetKinePostgres)
	}
	backend := postgresEndpoint(t)
	u, err := url.Parse(backend)
	if err != nil {
		t.Fatal(err)
	}
	stand := lockStand{link: newSlowLink(t, u.Host), gate: newRangeGate()}
	stand.a = kineClient(t, backend)
	u.Host = stand.link.listener.Addr().String()
	stand.b = gatedClient(t, startKine(t, u.String()), stand.gate)
	if stand.db, err = sql.Open("pgx", backend); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { stand.db.Close() })
	return stand
}

// slowLink passes a connection to the database on and holds every answer
// of the database back for the delay.
type slowLink struct {
	listener net.Listener
	target   string
	delay    atomic.Int64
	wg       sync.WaitGroup
}

func newSlowLink(t *testing.T, target string) *slowLink {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	link := &slowLink{listener: listener, target: target}
	link.wg.Add(1)
	go link.accept()
	t.Cleanup(func() {
		listener.Close()
		link.wg.Wait()
	})
	return link
}

func (l *slowLink) accept() {
	defer l.wg.Done()
	for {
		client, err := l.listener.Accept()
		if err != nil {
			return
		}
		server, err := net.Dial("tcp", l.target)
		if err != nil {
			client.Close()
			continue
		}
		l.wg.Add(2)
		go l.pass(server, client, false)
		go l.pass(client, server, true)
	}
}

// pass copies one direction until it ends, then closes both ends: the
// other direction ends with them.
func (l *slowLink) pass(to, from net.Conn, answers bool) {
	defer l.wg.Done()
	defer to.Close()
	defer from.Close()
	buf := make([]byte, 64<<10)
	for {
		n, err := from.Read(buf)
		if n > 0 {
			if answers {
				time.Sleep(time.Duration(l.delay.Load()))
			}
			if _, err := to.Write(buf[:n]); err != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// rangeGate, once armed, stops the next read of the queue of a mutex that a
// client sends, the one a waiting session makes before it opens its watch,
// until it is let through.
type rangeGate struct {
	armed    atomic.Bool
	stopped  chan struct{}
	resume   chan struct{}
	answered chan struct{}
}

func newRangeGate() *rangeGate {
	return &rangeGate{stopped: make(chan struct{}), resume: make(chan struct{}), answered: make(chan struct{})}
}

func (g *rangeGate) intercept(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	queue, ok := req.(*etcdserverpb.RangeRequest)
	if !ok || queue.MaxCreateRevision == 0 || !g.armed.Swap(false) {
		return invoker(ctx, method, req, reply, cc, opts...)
	}
	close(g.stopped)
	select {
	case <-g.resume:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer close(g.answered)
	return invoker(ctx, method, req, reply, cc, opts...)
}

func gatedClient(t *testing.T, endpoints []string, gate *rangeGate) *clientv3.Client {
	t.Helper()
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: requestTimeout,
		Logger:      zap.NewNop(),
		DialOptions: []grpc.DialOption{grpc.WithChainUnaryInterceptor(gate.intercept)},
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

// holdRows makes every insert of a row of the log that meets the condition
// wait: before the row is inserted, with its number taken already, or after
// it, before the commit. The returned function lets the inserts go on.
func holdRows(ctx context.Context, t *testing.T, db *sql.DB, when, condition string) (release func()) {
	t.Helper()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	for _, stmt := range []string{
		fmt.Sprintf("SELECT pg_advisory_lock(%d)", holdLock),
		fmt.Sprintf("CREATE OR REPLACE FUNCTION conformance_hold() RETURNS trigger AS $$ BEGIN PERFORM pg_advisory_xact_lock(%d); RETURN NEW; END $$ LANGUAGE plpgsql", holdLock),
		fmt.Sprintf("CREATE TRIGGER conformance_hold %s INSERT ON kine FOR EACH ROW WHEN (%s) EXECUTE FUNCTION conformance_hold()", when, condition),
	} {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	// the trigger stays: with the lock free it holds nothing, and dropping it
	// would wait for the held insert
	return sync.OnceFunc(func() {
		if _, err := conn.ExecContext(ctx, fmt.Sprintf("SELECT pg_advisory_unlock(%d)", holdLock)); err != nil {
			t.Errorf("letting the held insert go on: %v", err)
		}
	})
}

// waitCount returns once the query, which counts something, returns at
// least one.
func waitCount(ctx context.Context, t *testing.T, db *sql.DB, what, query string, args ...any) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 2*requestTimeout)
	defer cancel()
	for {
		var count int
		if err := db.QueryRowContext(ctx, query, args...).Scan(&count); err != nil {
			t.Fatalf("waiting for %s: %v", what, err)
		}
		if count > 0 {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", what, ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// waitHeld returns once an insert waits in holdRows.
func waitHeld(ctx context.Context, t *testing.T, db *sql.DB) {
	t.Helper()
	waitCount(ctx, t, db, "an insert to be held",
		"SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted AND database = (SELECT oid FROM pg_database WHERE datname = current_database())")
}

// lateCommit takes one mutex through two kine servers. The insert of the
// key of the first session is held, in the way asked for, while the second
// session asks for the mutex through the other kine, whose answers from the
// database take the delay; then the insert goes on. Both sessions have to
// get the mutex, the second only once the first has released it.
func lateCommit(t *testing.T, when string, held, delay time.Duration) {
	stand := newLockStand(t)
	ctx := recipeContext(t)
	firstSession, secondSession := newSession(ctx, t, stand.a, 60), newSession(ctx, t, stand.b, 60)
	firstKey := fmt.Sprintf("%s/%x", orderLockPrefix, firstSession.Lease())
	secondKey := fmt.Sprintf("%s/%x", orderLockPrefix, secondSession.Lease())

	acquired := make(chan *concurrency.Mutex, 2)
	failed := make(chan error, 2)
	lock := func(session *concurrency.Session) {
		mutex := concurrency.NewMutex(session, orderLockPrefix)
		go func() {
			if err := mutex.Lock(ctx); err != nil {
				failed <- err
				return
			}
			acquired <- mutex
		}()
	}
	next := func(why string) *concurrency.Mutex {
		t.Helper()
		select {
		case mutex := <-acquired:
			return mutex
		case err := <-failed:
			t.Fatalf("%s: lock: %v", why, err)
		case <-ctx.Done():
			t.Fatalf("%s: %v", why, ctx.Err())
		}
		return nil
	}

	release := holdRows(ctx, t, stand.db, when, fmt.Sprintf("NEW.name = '%s' AND NEW.deleted = 0", firstKey))
	lock(firstSession)
	waitHeld(ctx, t, stand.db)
	stand.link.delay.Store(int64(delay))
	lock(secondSession)
	waitCount(ctx, t, stand.db, "the key of the second session", "SELECT count(*) FROM kine WHERE name = $1", secondKey)
	time.Sleep(held)
	release()
	// the slow answers have done their part: the poll has looked at the
	// missing revision more than once while the insert was held
	stand.link.delay.Store(0)

	holder := next("no session got the mutex after the held insert went on")
	select {
	case other := <-acquired:
		t.Fatalf("the sessions of %s and of %s hold the mutex at once", holder.Key(), other.Key())
	case err := <-failed:
		t.Fatalf("lock of the other session: %v", err)
	case <-time.After(settleTime):
	}
	if err := holder.Unlock(ctx); err != nil {
		t.Fatalf("unlock of %s: %v", holder.Key(), err)
	}
	other := next("the other session did not get the mutex after the unlock")
	if other.Key() == holder.Key() {
		t.Fatalf("the session of %s got the mutex twice", holder.Key())
	}
}

// TestLateCommitDoesNotGrantTwice: the insert of the key of the first
// session is held for 3 seconds, longer than the second after which kine
// 0.18.0 went past a missing revision, while the second session takes the
// same mutex through the other kine. One session gets the mutex; the other
// one gets it only after the first has released it. The insert is held
// before the commit, the row inserted and not visible, and before the
// insert, the number taken and no row there.
func TestLateCommitDoesNotGrantTwice(t *testing.T) {
	for name, when := range map[string]string{"before the commit": "AFTER", "before the insert": "BEFORE"} {
		t.Run(name, func(t *testing.T) { lateCommit(t, when, 3*time.Second, 0) })
	}
}

// TestLateCommitWithSlowPoll: the same, and every answer of the database to
// the second kine takes 1.5 seconds: two looks of its poll at the missing
// revision are more than a second apart, which made kine 0.18.0 send the
// event behind it. The insert is held for 12 seconds: the transaction of
// the second session, of several slow answers, has the time to be answered
// if nothing makes it wait.
func TestLateCommitWithSlowPoll(t *testing.T) {
	for name, when := range map[string]string{"before the commit": "AFTER", "before the insert": "BEFORE"} {
		t.Run(name, func(t *testing.T) { lateCommit(t, when, 12*time.Second, 1500*time.Millisecond) })
	}
}

// TestWaiterSeesLateCommittedUnlock: a session holds the mutex and another
// one, on the second kine, waits for it and is about to read the queue. The
// delete of the key of the holder is held before its commit, and a key
// written through the second kine takes a higher revision meanwhile. The
// waiting session then reads the queue. When the delete is committed, below
// the revision of the other write, the waiting session has to get the
// mutex: a read answered with the key of the holder at the revision of the
// other write would leave it at a watch that is never sent the delete.
func TestWaiterSeesLateCommittedUnlock(t *testing.T) {
	stand := newLockStand(t)
	ctx := recipeContext(t)
	holder := concurrency.NewMutex(newSession(ctx, t, stand.a, 60), orderLockPrefix)
	if err := holder.Lock(ctx); err != nil {
		t.Fatalf("lock of the first session: %v", err)
	}

	stand.gate.armed.Store(true)
	locked := make(chan error, 1)
	go func() { locked <- concurrency.NewMutex(newSession(ctx, t, stand.b, 60), orderLockPrefix).Lock(ctx) }()
	select {
	case <-stand.gate.stopped:
	case err := <-locked:
		t.Fatalf("the second session did not wait behind the holder: lock returned %v", err)
	case <-ctx.Done():
		t.Fatalf("the second session did not come to the read of the queue: %v", ctx.Err())
	}

	release := holdRows(ctx, t, stand.db, "AFTER", fmt.Sprintf("NEW.name = '%s' AND NEW.deleted = 1", holder.Key()))
	unlocked := make(chan error, 1)
	go func() { unlocked <- holder.Unlock(ctx) }()
	waitHeld(ctx, t, stand.db)
	put(t, stand.b, "/order/other", "v")

	// the read is answered with the key of the holder still in the queue,
	// or it waits for the held delete: both have to end with the mutex
	close(stand.gate.resume)
	select {
	case <-stand.gate.answered:
	case <-time.After(settleTime):
	}
	release()
	if err := <-unlocked; err != nil {
		t.Fatalf("unlock of the first session: %v", err)
	}
	select {
	case err := <-locked:
		if err != nil {
			t.Fatalf("lock of the second session: %v", err)
		}
	case <-time.After(2 * requestTimeout):
		t.Fatalf("the second session did not get the mutex in %s after the unlock was committed", 2*requestTimeout)
	}
}
