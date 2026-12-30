package server_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/k3s-io/kine/pkg/lease"
	"github.com/k3s-io/kine/pkg/server"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

// A backend that does not order its revisions, as NATS: a transaction that
// creates its key is refused as before, with InvalidArgument, and writes
// nothing, since its answer could not wait for the rivals that commit late.
// A proclaim and a resign, which wait for nothing, are run.
func TestCreateOnBackendWithoutWaiter(t *testing.T) {
	backend := memoryBackend(t)
	kv := server.New(backend, &askedLessor{exists: true}, "", 0, "")

	resp, err := kv.Txn(t.Context(), acquireTxn(lockKey, sessionLease))
	if !errors.Is(err, server.ErrNotSupported) {
		t.Errorf("acquire: answer %v, error %v; want %v", resp, err, server.ErrNotSupported)
	}
	if kv := stored(t, backend, lockKey); kv != nil {
		t.Fatalf("acquire has written the key %+v, want nothing", kv)
	}

	created, err := backend.Create(t.Context(), lockKey, []byte("first"), 0)
	if err != nil {
		t.Fatal(err)
	}
	if resp, err := kv.Txn(t.Context(), proclaimTxn(lockKey, created, sessionLease)); err != nil || !resp.Succeeded {
		t.Errorf("proclaim: answer %v, error %v; want a success", resp, err)
	}
	if resp, err := kv.Txn(t.Context(), resignTxn(lockKey, created)); err != nil || !resp.Succeeded {
		t.Errorf("resign: answer %v, error %v; want a success", resp, err)
	}
	if kv := stored(t, backend, lockKey); kv != nil {
		t.Errorf("the key is left as %+v after the resign", kv)
	}
}

// The answer of an acquire waits for the settled revision: the one of its
// write when it has created the key, and the create revision of the key
// when the key is there already, whatever was written since. A proclaim
// and a resign wait for nothing.
func TestCreateWaitsForSettledRevision(t *testing.T) {
	backend := memoryBackend(t)
	settled := &settledStub{}
	kv := server.New(ordered(backend, settled), &askedLessor{exists: true}, "", 0, "")
	wantWaited := func(what string, want ...int64) {
		t.Helper()
		if !slices.Equal(settled.waited, want) {
			t.Errorf("%s has waited for the revisions %v, want %v", what, settled.waited, want)
		}
		settled.waited = nil
	}

	resp, err := kv.Txn(t.Context(), acquireTxn(lockKey, sessionLease))
	if err != nil || !resp.Succeeded {
		t.Fatalf("acquire: answer %v, error %v; want a success", resp, err)
	}
	created := resp.Header.Revision
	wantWaited("the acquire", created)

	if _, err := backend.Create(t.Context(), "/other", nil, 0); err != nil {
		t.Fatal(err)
	}
	resp, err = kv.Txn(t.Context(), acquireTxn(lockKey, sessionLease))
	if err != nil || resp.Succeeded {
		t.Fatalf("acquire sent again: answer %v, error %v; want a failed comparison", resp, err)
	}
	if own := resp.Responses[0].GetResponseRange().Kvs; len(own) != 1 || own[0].CreateRevision != created {
		t.Errorf("acquire sent again has read the own key as %v, want it with the create revision %d", own, created)
	}
	wantWaited("the acquire sent again", created)

	if resp, err := kv.Txn(t.Context(), proclaimTxn(lockKey, created, sessionLease)); err != nil || !resp.Succeeded {
		t.Errorf("proclaim: answer %v, error %v; want a success", resp, err)
	}
	if resp, err := kv.Txn(t.Context(), resignTxn(lockKey, created)); err != nil || !resp.Succeeded {
		t.Errorf("resign: answer %v, error %v; want a success", resp, err)
	}
	wantWaited("the proclaim and the resign")
}

// mortalBackend refuses a delete on a context that has ended, as a
// database does.
type mortalBackend struct {
	server.Backend
}

func (b *mortalBackend) Delete(ctx context.Context, key string, revision int64) (int64, *server.KeyValue, bool, error) {
	if err := ctx.Err(); err != nil {
		return 0, nil, false, err
	}
	return b.Backend.Delete(ctx, key, revision)
}

// The poll of the log stands on a missing revision and the wait of an
// acquire does not end before the deadline of the client. The answer is
// the error of that deadline, and the key the acquire has written stays
// under its lease, as in etcd when a transaction is applied and its answer
// is lost: the session finds it when it asks again, and it goes with the
// lease when the session gives up. Meanwhile a plain delete of a key and a
// resign, which let a lock go, are answered at once.
func TestCreateTimesOutWhilePollStands(t *testing.T) {
	backend := memoryBackend(t)
	held, err := backend.Create(t.Context(), "/lock/held", []byte("held"), 0)
	if err != nil {
		t.Fatal(err)
	}
	leader, err := backend.Create(t.Context(), "/election/leader", []byte("leader"), 0)
	if err != nil {
		t.Fatal(err)
	}
	settled := &settledStub{stands: true}
	kv := server.New(ordered(&mortalBackend{backend}, settled), &askedLessor{exists: true}, "", 0, "")

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		start := time.Now()
		resp, err := kv.Txn(ctx, acquireTxn(lockKey, sessionLease))
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("acquire: answer %v, error %v; want the deadline error", resp, err)
		}
		if waited := time.Since(start); waited != 5*time.Second {
			t.Errorf("acquire was answered after %s, want at the deadline of 5s", waited)
		}
	})
	if len(settled.waited) != 1 {
		t.Errorf("the acquire has waited for the revisions %v, want one", settled.waited)
	}
	if left := stored(t, backend, lockKey); left == nil || left.Lease != sessionLease {
		t.Errorf("the key of the acquire is %+v, want it left under the lease %d", left, sessionLease)
	}

	if resp, err := kv.DeleteRange(t.Context(), &etcdserverpb.DeleteRangeRequest{Key: []byte("/lock/held")}); err != nil || resp.Deleted != 1 {
		t.Errorf("delete while the poll stands: answer %v, error %v; want one key deleted", resp, err)
	}
	if resp, err := kv.Txn(t.Context(), resignTxn("/election/leader", leader)); err != nil || !resp.Succeeded {
		t.Errorf("resign while the poll stands: answer %v, error %v; want a success", resp, err)
	}
	if left := stored(t, backend, "/lock/held"); left != nil {
		t.Errorf("the deleted key is left as %+v, created at %d", left, held)
	}
	if len(settled.waited) != 1 {
		t.Errorf("the delete and the resign have waited for a revision: %v", settled.waited)
	}
}

// The lease of a session is ended by another kine a moment ago. The acquire
// is refused with ErrLeaseNotFound and leaves no key, also when the lease
// has ended after the acquire has written its key: the lease is asked for
// once more after the wait for the settled revision.
func TestTxnRejectsLeaseRevokedMomentAgo(t *testing.T) {
	for when, wantWaits := range map[string]int{"before the acquire": 0, "during the wait for the settled revision": 1} {
		t.Run(when, func(t *testing.T) {
			backend := memoryBackend(t)
			endLease := func() {
				if _, _, deleted, err := backend.Delete(context.Background(), leaseRecord, 0); err != nil || !deleted {
					t.Errorf("the end of the lease: deleted %v, error %v", deleted, err)
				}
			}
			settled := &settledStub{}
			if wantWaits == 0 {
				endLease()
			} else {
				settled.onWait = endLease
			}
			kv := server.New(ordered(backend, settled), lease.New(backend), "", 0, "")

			resp, err := kv.Txn(t.Context(), acquireTxn(lockKey, sessionLease))
			if !errors.Is(err, server.ErrLeaseNotFound) {
				t.Errorf("answer %v, error %v; want %v", resp, err, server.ErrLeaseNotFound)
			}
			if len(settled.waited) != wantWaits {
				t.Errorf("the acquire has waited for the revisions %v, want %d of them", settled.waited, wantWaits)
			}
			if left := stored(t, backend, lockKey); left != nil {
				t.Errorf("the key of the acquire is left as %+v, want it deleted", left)
			}
		})
	}
}

// brokenBackend fails the reads a test names: of the record of the lease
// once the key is written, or of a range of keys.
type brokenBackend struct {
	server.Backend
	failRecord, failList bool
	recordReads          int
}

var errStorageDown = errors.New("storage is down")

func (b *brokenBackend) Get(ctx context.Context, key string, revision int64, keysOnly bool) (int64, *server.KeyValue, error) {
	if b.failRecord && key == leaseRecord {
		if b.recordReads++; b.recordReads > 1 {
			return 0, nil, errStorageDown
		}
	}
	return b.Backend.Get(ctx, key, revision, keysOnly)
}

func (b *brokenBackend) List(ctx context.Context, key, end string, limit, revision int64, keysOnly bool) (int64, []*server.KeyValue, error) {
	if b.failList {
		return 0, nil, errStorageDown
	}
	return b.Backend.List(ctx, key, end, limit, revision, keysOnly)
}

// An acquire has created its key and the storage fails before the answer
// is whole: at the read of the record of the lease, or at the read of the
// queue. The client gets the error of the storage, and the key stays under
// its lease: nothing says that the lease is gone, and a delete here could
// take the key from under the same session asking again.
func TestCreateStaysWhenItCannotBeAnswered(t *testing.T) {
	cases := map[string]brokenBackend{
		"the read of the lease record fails": {failRecord: true},
		"the read of the queue fails":        {failList: true},
	}
	for name, broken := range cases {
		t.Run(name, func(t *testing.T) {
			storage := memoryBackend(t)
			broken.Backend = storage
			kv := server.New(ordered(&broken, &settledStub{}), lease.New(&broken), "", 0, "")

			resp, err := kv.Txn(t.Context(), acquireTxn(lockKey, sessionLease))
			if !errors.Is(err, errStorageDown) {
				t.Errorf("answer %v, error %v; want the error of the storage", resp, err)
			}
			if left := stored(t, storage, lockKey); left == nil || left.Lease != sessionLease {
				t.Errorf("the key of the acquire is %+v, want it left under the lease %d", left, sessionLease)
			}
		})
	}
}
