package server_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/k3s-io/kine/pkg/lease"
	"github.com/k3s-io/kine/pkg/server"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

// heldDeleteBackend makes the delete of one key wait until it is let go,
// and tells that it has come.
type heldDeleteBackend struct {
	server.Backend
	key     string
	reached chan struct{}
	release chan struct{}
	once    sync.Once
}

func holdDelete(backend server.Backend, key string) *heldDeleteBackend {
	return &heldDeleteBackend{Backend: backend, key: key, reached: make(chan struct{}), release: make(chan struct{})}
}

func (b *heldDeleteBackend) Delete(ctx context.Context, key string, revision int64) (int64, *server.KeyValue, bool, error) {
	if key == b.key {
		b.once.Do(func() { close(b.reached) })
		<-b.release
	}
	return b.Backend.Delete(ctx, key, revision)
}

// ownKey returns the key of the session as an answer of an acquire names it:
// in the read of the branch where the key was there already.
func ownKey(resp *etcdserverpb.TxnResponse) *etcdserverpb.ResponseOp {
	if resp == nil || resp.Succeeded || len(resp.Responses) == 0 || len(resp.Responses[0].GetResponseRange().GetKvs()) == 0 {
		return nil
	}
	return resp.Responses[0]
}

// An acquire has created its key and is not answered before the deadline
// of the client; the session sends the acquire again, as the client of etcd
// does after an error, while the first one is still at work in kine. The
// second acquire is answered with the key of the session: the session takes
// it for its place in the queue. So the key has to be in the storage once
// both are done, also when a delete of the first acquire, if it makes one,
// is committed only after the second answer: a session that is told that
// its key is there and has none holds the lock beside the next holder.
func TestRetriedAcquireKeepsItsKey(t *testing.T) {
	storage := memoryBackend(t)
	synctest.Test(t, func(t *testing.T) {
		// the channels of the held delete belong to the bubble: the wait
		// for them lets the time go on to the deadline
		held := holdDelete(storage, lockKey)
		standing := server.New(ordered(held, &settledStub{stands: true}), &askedLessor{exists: true}, "", 0, "")
		moving := server.New(ordered(held, &settledStub{}), &askedLessor{exists: true}, "", 0, "")

		first := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			_, err := standing.Txn(ctx, acquireTxn(lockKey, sessionLease))
			first <- err
		}()
		// the first acquire is over, or it is in the delete of its key
		var firstErr error
		answered := false
		select {
		case firstErr = <-first:
			answered = true
		case <-held.reached:
		}

		resp, err := moving.Txn(t.Context(), acquireTxn(lockKey, sessionLease))
		if err != nil {
			t.Fatalf("the second acquire: %v", err)
		}
		close(held.release)
		if !answered {
			firstErr = <-first
		}
		if !errors.Is(firstErr, context.DeadlineExceeded) {
			t.Errorf("the first acquire: error %v, want the deadline error", firstErr)
		}

		told := ownKey(resp)
		if told == nil {
			t.Fatalf("the second acquire was answered with %v, want the key of the session as it stands", resp)
		}
		created := told.GetResponseRange().Kvs[0].CreateRevision
		left := stored(t, storage, lockKey)
		if left == nil {
			t.Fatalf("the second acquire was told that the key of the session stands, created at revision %d, and the storage has no such key", created)
		}
		if left.CreateRevision != created || left.Lease != sessionLease {
			t.Errorf("the key is left as %+v, want it created at %d under the lease %d", left, created, sessionLease)
		}
	})
}

// The lease of a session is ended by another kine while the acquire of the
// session waits, so the acquire is refused and deletes its key again. The
// session asks once more while that delete is under way, through another
// kine. The second acquire is refused
// with ErrLeaseNotFound as well: told that its key stands, the session
// would take a lock whose key is gone a moment later.
func TestRetriedAcquireOfEndedLeaseIsRefused(t *testing.T) {
	storage := memoryBackend(t)
	held := holdDelete(storage, lockKey)
	ending := &settledStub{}
	ending.onWait = func() {
		if _, _, deleted, err := storage.Delete(context.Background(), leaseRecord, 0); err != nil || !deleted {
			t.Errorf("the end of the lease: deleted %v, error %v", deleted, err)
		}
	}
	firstKine := server.New(ordered(held, ending), lease.New(storage), "", 0, "")
	secondKine := server.New(ordered(held, &settledStub{}), lease.New(storage), "", 0, "")

	first := make(chan error, 1)
	go func() {
		_, err := firstKine.Txn(context.Background(), acquireTxn(lockKey, sessionLease))
		first <- err
	}()
	select {
	case <-held.reached:
	case err := <-first:
		t.Fatalf("the first acquire ended with %v before the delete of its key", err)
	}

	resp, err := secondKine.Txn(t.Context(), acquireTxn(lockKey, sessionLease))
	if !errors.Is(err, server.ErrLeaseNotFound) {
		t.Errorf("the second acquire: answer %v, error %v; want %v", resp, err, server.ErrLeaseNotFound)
	}
	close(held.release)
	if err := <-first; !errors.Is(err, server.ErrLeaseNotFound) {
		t.Errorf("the first acquire: error %v, want %v", err, server.ErrLeaseNotFound)
	}
	if left := stored(t, storage, lockKey); left != nil {
		t.Errorf("the key of the ended lease is left as %+v", left)
	}
}
