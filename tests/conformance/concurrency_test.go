package conformance

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
)

// The sessions, mutexes and elections of the etcd client
// (go.etcd.io/etcd/client/v3/concurrency), used the way Talos uses them.

const (
	// recipeTimeout bounds a whole test of a recipe: the wait is for the
	// lock or for the end of a lease, never for this time.
	recipeTimeout = 2 * time.Minute
	// sessionTTL is the time to live, in seconds, of a session that has to end.
	sessionTTL = 2
)

func recipeContext(t testing.TB) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), recipeTimeout)
	t.Cleanup(cancel)
	return ctx
}

// newSession returns a session with the time to live, in seconds. It is
// left to its lease at the end of the test: the server goes with the test.
func newSession(ctx context.Context, t testing.TB, c *clientv3.Client, ttl int) *concurrency.Session {
	t.Helper()
	session, err := concurrency.NewSession(c, concurrency.WithContext(ctx), concurrency.WithTTL(ttl))
	if err != nil {
		t.Fatalf("new session: %v", err)
	}
	t.Cleanup(session.Orphan)
	return session
}

// waitKeys returns once exactly n keys are under the prefix.
func waitKeys(ctx context.Context, t testing.TB, c *clientv3.Client, prefix string, n int) {
	t.Helper()
	for {
		resp, err := c.Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithKeysOnly())
		if err != nil {
			t.Fatalf("waiting for %d keys under %s: %v", n, prefix, err)
		}
		if len(resp.Kvs) == n {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%d keys under %s, want %d: %v", len(resp.Kvs), prefix, n, ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// lockLater takes the mutex in the background and returns the channel the
// result comes to, once the key of the session stands in the queue behind
// the queued keys that are there already.
func lockLater(ctx context.Context, t testing.TB, c *clientv3.Client, mutex *concurrency.Mutex, prefix string, queued int) <-chan error {
	t.Helper()
	locked := make(chan error, 1)
	go func() { locked <- mutex.Lock(ctx) }()
	waitKeys(ctx, t, c, prefix, queued+1)
	select {
	case err := <-locked:
		t.Fatalf("the mutex was taken behind %d keys of others, error %v; want it to wait", queued, err)
	default:
	}
	return locked
}

// wantLocked waits for the result of lockLater, which has to be the lock.
func wantLocked(ctx context.Context, t testing.TB, locked <-chan error) {
	t.Helper()
	select {
	case err := <-locked:
		if err != nil {
			t.Fatalf("lock: %v", err)
		}
	case <-ctx.Done():
		t.Fatalf("the waiting session did not get the lock: %v", ctx.Err())
	}
}

// 8 sessions take and release one mutex 50 times each. A counter raised
// under the lock never shows two holders, and every one of the 400 locks
// and unlocks succeeds.
func TestMutexExcludes(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const sessions, rounds = 8, 50
		ctx := recipeContext(t)
		var holders atomic.Int32
		var wg sync.WaitGroup
		failures := make(chan error, sessions)
		for i := range sessions {
			mutex := concurrency.NewMutex(newSession(ctx, t, c, 60), "/recipe/excludes/")
			wg.Add(1)
			go func() {
				defer wg.Done()
				for round := range rounds {
					if err := mutex.Lock(ctx); err != nil {
						failures <- fmt.Errorf("session %d, lock %d: %w", i, round, err)
						return
					}
					if n := holders.Add(1); n != 1 {
						failures <- fmt.Errorf("session %d, lock %d: %d sessions hold the mutex", i, round, n)
					}
					holders.Add(-1)
					if err := mutex.Unlock(ctx); err != nil {
						failures <- fmt.Errorf("session %d, unlock %d: %w", i, round, err)
						return
					}
				}
			}()
		}
		wg.Wait()
		close(failures)
		for err := range failures {
			t.Error(err)
		}
		wantNoKeys(ctx, t, c, "/recipe/excludes/")
	})
}

// A session holds the mutex, four others ask for it one after another.
// When each holder releases it, they get it in the order they asked.
func TestMutexFIFO(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const prefix, waiters = "/recipe/fifo/", 4
		ctx := recipeContext(t)
		holder := concurrency.NewMutex(newSession(ctx, t, c, 60), prefix)
		if err := holder.Lock(ctx); err != nil {
			t.Fatalf("lock of the first session: %v", err)
		}

		var mu sync.Mutex
		var order []int
		var wg sync.WaitGroup
		for i := range waiters {
			mutex := concurrency.NewMutex(newSession(ctx, t, c, 60), prefix)
			locked := lockLater(ctx, t, c, mutex, prefix, i+1)
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := <-locked; err != nil {
					return
				}
				mu.Lock()
				order = append(order, i)
				mu.Unlock()
				_ = mutex.Unlock(ctx)
			}()
		}
		if err := holder.Unlock(ctx); err != nil {
			t.Fatalf("unlock of the first session: %v", err)
		}
		wg.Wait()
		if want := []int{0, 1, 2, 3}; !slices.Equal(order, want) {
			t.Errorf("the waiting sessions got the mutex in the order %v, want %v", order, want)
		}
	})
}

// The upgrade lock of Talos: a session with a context and a time to live, a
// try of the mutex, then an unlock and a close of the session. While one
// session holds the mutex, the try of another returns ErrLocked and leaves
// no key of its own in the queue. After the unlock and the close the other
// session takes the mutex at its next try.
func TestMutexTryLock(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const prefix = "/recipe/try/"
		ctx := recipeContext(t)
		holderSession := newSession(ctx, t, c, 60)
		holder := concurrency.NewMutex(holderSession, prefix)
		if err := holder.TryLock(ctx); err != nil {
			t.Fatalf("try of a free mutex: %v", err)
		}

		otherSession := newSession(ctx, t, c, 60)
		if err := concurrency.NewMutex(otherSession, prefix).TryLock(ctx); !errors.Is(err, concurrency.ErrLocked) {
			t.Fatalf("try of a held mutex returned %v, want ErrLocked", err)
		}
		checkRange(t, c, prefix, []string{holder.Key()}, clientv3.WithPrefix())

		if err := holder.Unlock(ctx); err != nil {
			t.Fatalf("unlock: %v", err)
		}
		if err := holderSession.Close(); err != nil {
			t.Fatalf("close of the session: %v", err)
		}
		other := concurrency.NewMutex(otherSession, prefix)
		if err := other.TryLock(ctx); err != nil {
			t.Fatalf("try of the released mutex: %v", err)
		}
		checkRange(t, c, prefix, []string{other.Key()}, clientv3.WithPrefix())
	})
}

// The lock of Talos: the holder releases the mutex by a revoke of the lease
// of its session, without an unlock. The session that waits gets the mutex
// then and not before; the key of the first holder is gone.
func TestMutexReleasedByRevoke(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const prefix = "/recipe/revoke/"
		ctx := recipeContext(t)
		holderSession, err := concurrency.NewSession(c)
		if err != nil {
			t.Fatalf("new session: %v", err)
		}
		t.Cleanup(holderSession.Orphan)
		if err := concurrency.NewMutex(holderSession, prefix).Lock(ctx); err != nil {
			t.Fatalf("lock of the first session: %v", err)
		}
		waiter := concurrency.NewMutex(newSession(ctx, t, c, 60), prefix)
		locked := lockLater(ctx, t, c, waiter, prefix, 1)

		holderSession.Orphan()
		if _, err := c.Revoke(ctx, holderSession.Lease()); err != nil {
			t.Fatalf("revoke of the lease of the holder: %v", err)
		}
		wantLocked(ctx, t, locked)
		checkRange(t, c, prefix, []string{waiter.Key()}, clientv3.WithPrefix())
	})
}

// The holder of the mutex stops renewing the lease of its session, of 2
// seconds. The session that waits gets the mutex when the lease has ended:
// not earlier than 2 seconds after the session was made.
func TestMutexReleasedByExpiry(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const prefix = "/recipe/expiry/"
		ctx := recipeContext(t)
		made := time.Now()
		holderSession := newSession(ctx, t, c, sessionTTL)
		if err := concurrency.NewMutex(holderSession, prefix).Lock(ctx); err != nil {
			t.Fatalf("lock of the first session: %v", err)
		}
		waiter := concurrency.NewMutex(newSession(ctx, t, c, 60), prefix)
		locked := lockLater(ctx, t, c, waiter, prefix, 1)

		holderSession.Orphan()
		wantLocked(ctx, t, locked)
		if waited := time.Since(made); waited < sessionTTL*time.Second {
			t.Errorf("the waiting session got the mutex %s after the session of the holder was made, want not earlier than %d seconds", waited, sessionTTL)
		}
		checkRange(t, c, prefix, []string{waiter.Key()}, clientv3.WithPrefix())
	})
}

// The lease of a session is revoked by somebody else: the session notices
// it at its next keep alive and closes its Done channel.
func TestSessionDoneOnExpiry(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		ctx := recipeContext(t)
		session := newSession(ctx, t, c, sessionTTL)
		select {
		case <-session.Done():
			t.Fatal("the session is done while its lease is there")
		default:
		}
		if _, err := c.Revoke(ctx, session.Lease()); err != nil {
			t.Fatalf("revoke of the lease of the session: %v", err)
		}
		select {
		case <-session.Done():
		case <-ctx.Done():
			t.Fatalf("the session is not done after the revoke of its lease: %v", ctx.Err())
		}
	})
}

// A session waits for a held mutex and its lease, of 2 seconds, ends
// meanwhile: its key leaves the queue. When the holder releases the mutex,
// the lock of the waiting session returns ErrSessionExpired.
func TestLockAfterSessionExpired(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const prefix = "/recipe/expired/"
		ctx := recipeContext(t)
		holder := concurrency.NewMutex(newSession(ctx, t, c, 60), prefix)
		if err := holder.Lock(ctx); err != nil {
			t.Fatalf("lock of the first session: %v", err)
		}
		waiterSession := newSession(ctx, t, c, sessionTTL)
		locked := lockLater(ctx, t, c, concurrency.NewMutex(waiterSession, prefix), prefix, 1)

		waiterSession.Orphan()
		waitKeys(ctx, t, c, prefix, 1)
		if err := holder.Unlock(ctx); err != nil {
			t.Fatalf("unlock of the first session: %v", err)
		}
		select {
		case err := <-locked:
			if !errors.Is(err, concurrency.ErrSessionExpired) {
				t.Fatalf("lock of the session whose lease has ended returned %v, want ErrSessionExpired", err)
			}
		case <-ctx.Done():
			t.Fatalf("the lock of the session whose lease has ended did not return: %v", ctx.Err())
		}
	})
}

// campaignLater campaigns in the background and returns the channel the
// result comes to, once the key of the candidate stands behind the leader.
func campaignLater(ctx context.Context, t testing.TB, c *clientv3.Client, election *concurrency.Election, prefix, value string) <-chan error {
	t.Helper()
	elected := make(chan error, 1)
	go func() { elected <- election.Campaign(ctx, value) }()
	waitKeys(ctx, t, c, prefix, 2)
	select {
	case err := <-elected:
		t.Fatalf("the campaign of %s ended while another session leads, error %v; want it to wait", value, err)
	default:
	}
	return elected
}

func wantLeader(ctx context.Context, t testing.TB, election *concurrency.Election, value string) {
	t.Helper()
	resp, err := election.Leader(ctx)
	if err != nil {
		t.Fatalf("leader: %v", err)
	}
	if len(resp.Kvs) != 1 || string(resp.Kvs[0].Value) != value {
		t.Fatalf("the leader is %v, want %s", resp.Kvs, value)
	}
}

// Two sessions campaign in one election. The first leads; when it resigns,
// the second one, which waited, leads. The first campaigns again and waits;
// the leader stops renewing its lease of 2 seconds, and when the lease has
// ended the first leads again. Leader shows the leader every time.
func TestElectionFailover(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const prefix = "/recipe/election/"
		ctx := recipeContext(t)
		one := concurrency.NewElection(newSession(ctx, t, c, 60), prefix)
		twoSession := newSession(ctx, t, c, sessionTTL)
		two := concurrency.NewElection(twoSession, prefix)

		if err := one.Campaign(ctx, "one"); err != nil {
			t.Fatalf("campaign of one: %v", err)
		}
		wantLeader(ctx, t, two, "one")
		elected := campaignLater(ctx, t, c, two, prefix, "two")
		if err := one.Resign(ctx); err != nil {
			t.Fatalf("resign of one: %v", err)
		}
		wantLocked(ctx, t, elected)
		wantLeader(ctx, t, one, "two")

		elected = campaignLater(ctx, t, c, one, prefix, "one again")
		twoSession.Orphan()
		wantLocked(ctx, t, elected)
		wantLeader(ctx, t, two, "one again")
	})
}
