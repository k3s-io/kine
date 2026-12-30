package conformance

import (
	"context"
	"fmt"
	"testing"
	"time"

	"go.etcd.io/etcd/client/v3/concurrency"
)

// unansweredAcquire asks for a mutex nobody holds while the poll of kine
// stands on a row that is held before its commit, with a deadline of the
// client that comes first: the acquire has created its key and is not
// answered. Then the held row goes on. As in etcd, where the transaction
// was applied and its answer got lost, the key of the session is there. The
// session and its mutex are returned.
func unansweredAcquire(ctx context.Context, t *testing.T, stand lockStand) (*concurrency.Session, *concurrency.Mutex) {
	t.Helper()
	const heldKey = "/order/held"
	session := newSession(ctx, t, stand.a, 60)
	mutex := concurrency.NewMutex(session, orderLockPrefix)

	release := holdRows(ctx, t, stand.db, "AFTER", fmt.Sprintf("NEW.name = '%s'", heldKey))
	written := make(chan error, 1)
	go func() {
		_, err := stand.a.Put(ctx, heldKey, "v")
		written <- err
	}()
	waitHeld(ctx, t, stand.db)

	short, cancel := context.WithTimeout(ctx, 2*time.Second)
	err := mutex.Lock(short)
	cancel()
	if err == nil {
		t.Fatal("the lock was answered while the poll stands on a held row")
	}
	release()
	if err := <-written; err != nil {
		t.Fatalf("the held write: %v", err)
	}
	left, getErr := stand.a.Get(requestContext(t), mutex.Key())
	if getErr != nil || len(left.Kvs) != 1 || left.Kvs[0].Lease != int64(session.Lease()) {
		t.Fatalf("after an acquire that was not answered (%v) the read of the key of the session gives %v, error %v; want the key under the lease %x", err, left.Kvs, getErr, session.Lease())
	}
	return session, mutex
}

// TestUnansweredAcquireIsRetried: the session asks again, as the client of
// etcd does after an error. It gets the mutex with the key it has created
// the first time, and a rival waits behind it until the unlock.
func TestUnansweredAcquireIsRetried(t *testing.T) {
	stand := newLockStand(t)
	ctx := recipeContext(t)
	_, mutex := unansweredAcquire(ctx, t, stand)
	created := get(t, stand.a, mutex.Key()).CreateRevision

	if err := mutex.Lock(ctx); err != nil {
		t.Fatalf("the second lock of the session: %v", err)
	}
	if left := get(t, stand.a, mutex.Key()); left == nil || left.CreateRevision != created {
		t.Fatalf("the session holds the mutex and its key is %v, want the one created at revision %d", left, created)
	}
	rival := concurrency.NewMutex(newSession(ctx, t, stand.a, 60), orderLockPrefix)
	locked := make(chan error, 1)
	go func() { locked <- rival.Lock(ctx) }()
	select {
	case err := <-locked:
		t.Fatalf("the lock of a rival returned %v while the session holds the mutex", err)
	case <-time.After(settleTime):
	}
	if err := mutex.Unlock(ctx); err != nil {
		t.Fatalf("unlock: %v", err)
	}
	wantLocked(ctx, t, locked)
}

// TestUnansweredAcquireGoesWithSession: the client gives up and closes its
// session. The key goes with the lease: a rival gets the mutex.
func TestUnansweredAcquireGoesWithSession(t *testing.T) {
	stand := newLockStand(t)
	ctx := recipeContext(t)
	session, mutex := unansweredAcquire(ctx, t, stand)

	if err := session.Close(); err != nil {
		t.Fatalf("close of the session: %v", err)
	}
	left, err := stand.a.Get(requestContext(t), mutex.Key())
	if err != nil || len(left.Kvs) != 0 {
		t.Fatalf("the session is closed and the read of its key gives %v, error %v; want no key", left.Kvs, err)
	}
	if err := concurrency.NewMutex(newSession(ctx, t, stand.a, 60), orderLockPrefix).Lock(ctx); err != nil {
		t.Fatalf("lock of a rival after the close: %v", err)
	}
}
