package server_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/drivers/memory"
	"github.com/k3s-io/kine/pkg/server"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	lockPrefix = "/lock/"
	lockKey    = "/lock/1f"
	// sessionLease is the lease of the session that sends the transactions.
	sessionLease = server.FirstLeaseID + 0x1f
)

// leaseRecord is where the lessor keeps the lease of the session.
var leaseRecord = fmt.Sprintf("/kine/leases/%d", sessionLease)

func createdAt(key string, revision int64) []*etcdserverpb.Compare {
	return []*etcdserverpb.Compare{{
		Key: []byte(key), Target: etcdserverpb.Compare_CREATE, Result: etcdserverpb.Compare_EQUAL,
		TargetUnion: &etcdserverpb.Compare_CreateRevision{CreateRevision: revision},
	}}
}

func putOp(key string, lease int64) *etcdserverpb.RequestOp {
	return &etcdserverpb.RequestOp{Request: &etcdserverpb.RequestOp_RequestPut{
		RequestPut: &etcdserverpb.PutRequest{Key: []byte(key), Value: []byte("v"), Lease: lease},
	}}
}

func getOp(key string) *etcdserverpb.RequestOp {
	return &etcdserverpb.RequestOp{Request: &etcdserverpb.RequestOp_RequestRange{
		RequestRange: &etcdserverpb.RangeRequest{Key: []byte(key)},
	}}
}

// oldestOp reads the oldest key of the queue, as the mutex does.
func oldestOp(prefix string) *etcdserverpb.RequestOp {
	return &etcdserverpb.RequestOp{Request: &etcdserverpb.RequestOp_RequestRange{RequestRange: oldestRange(prefix)}}
}

func oldestRange(prefix string) *etcdserverpb.RangeRequest {
	return &etcdserverpb.RangeRequest{
		Key: []byte(prefix), RangeEnd: []byte(prefix[:len(prefix)-1] + "0"), Limit: 1,
		SortTarget: etcdserverpb.RangeRequest_CREATE, SortOrder: etcdserverpb.RangeRequest_ASCEND,
	}
}

// acquireTxn is the transaction a mutex takes its place in the queue with.
func acquireTxn(key string, lease int64) *etcdserverpb.TxnRequest {
	return &etcdserverpb.TxnRequest{
		Compare: createdAt(key, 0),
		Success: []*etcdserverpb.RequestOp{putOp(key, lease), oldestOp(lockPrefix)},
		Failure: []*etcdserverpb.RequestOp{getOp(key), oldestOp(lockPrefix)},
	}
}

// proclaimTxn is the transaction a leader rewrites its key with.
func proclaimTxn(key string, created, lease int64) *etcdserverpb.TxnRequest {
	return &etcdserverpb.TxnRequest{Compare: createdAt(key, created), Success: []*etcdserverpb.RequestOp{putOp(key, lease)}}
}

// resignTxn is the transaction a leader deletes its key with.
func resignTxn(key string, created int64) *etcdserverpb.TxnRequest {
	return &etcdserverpb.TxnRequest{Compare: createdAt(key, created), Success: []*etcdserverpb.RequestOp{
		{Request: &etcdserverpb.RequestOp_RequestDeleteRange{RequestDeleteRange: &etcdserverpb.DeleteRangeRequest{Key: []byte(key)}}},
	}}
}

func memoryBackend(t *testing.T) server.Backend {
	t.Helper()
	_, backend, err := memory.New(t.Context(), &sync.WaitGroup{}, &drivers.Config{})
	if err != nil {
		t.Fatal(err)
	}
	// the record the lessor keeps of the lease of the session
	if _, err := backend.Create(t.Context(), leaseRecord, []byte("60"), 0); err != nil {
		t.Fatal(err)
	}
	return backend
}

// settledStub is the order of revisions of a backend, as a test sets it.
type settledStub struct {
	mu sync.Mutex
	// waited are the revisions WaitSettled was called with.
	waited []int64
	// stands makes WaitSettled wait for the end of its context: the poll
	// of the log stands on a missing revision.
	stands bool
	// settled is what SettledRevision returns.
	settled int64
	// stored is what StoredRevision returns: the highest revision of the
	// storage itself; asked counts the calls.
	// storedErr is the error of StoredRevision.
	stored    int64
	asked     int
	storedErr error
	// onWait is called by WaitSettled before it returns.
	onWait func()
}

func (s *settledStub) WaitSettled(ctx context.Context, rev int64) error {
	s.mu.Lock()
	s.waited = append(s.waited, rev)
	s.mu.Unlock()
	if s.onWait != nil {
		s.onWait()
	}
	if s.stands {
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}

func (s *settledStub) SettledRevision(context.Context) (int64, error) {
	return s.settled, nil
}

func (s *settledStub) StoredRevision(context.Context) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.asked++
	return s.stored, s.storedErr
}

// ordered returns the backend as one that orders its revisions.
func ordered(backend server.Backend, settled *settledStub) server.Backend {
	return struct {
		server.Backend
		server.RevisionWaiter
	}{backend, settled}
}

// stored returns the key as the storage has it, nil when it is not there.
func stored(t *testing.T, backend server.Backend, key string) *server.KeyValue {
	t.Helper()
	_, kv, err := backend.Get(context.Background(), key, 0, false)
	if err != nil {
		t.Fatalf("get %s: %v", key, err)
	}
	return kv
}

// A transaction of a recipe writes under a lease the lessor has, or under
// none. A lease number below 2^30 is the time to live of a key of the old
// kind, never a session: the acquire of a mutex and the proclaim of a
// leader under the number 60 are refused with ErrLeaseNotFound and nothing
// is written. So are a lease the lessor does not have, and a lessor that
// fails, with its error.
func TestRecipeTxnRejectsLegacyLease(t *testing.T) {
	down := errors.New("storage is down")
	cases := []struct {
		name    string
		lease   int64
		lessor  askedLessor
		wantErr error
	}{
		{name: "the legacy lease 60", lease: 60, lessor: askedLessor{exists: true}, wantErr: server.ErrLeaseNotFound},
		{name: "the highest legacy lease number", lease: server.FirstLeaseID - 1, lessor: askedLessor{exists: true}, wantErr: server.ErrLeaseNotFound},
		{name: "a lease the lessor does not have", lease: sessionLease, wantErr: server.ErrLeaseNotFound},
		{name: "a lessor that fails", lease: sessionLease, lessor: askedLessor{err: down}, wantErr: down},
		{name: "a lease the lessor has", lease: sessionLease, lessor: askedLessor{exists: true}},
		{name: "no lease", lease: 0},
	}
	for _, tc := range cases {
		t.Run(tc.name+"/acquire", func(t *testing.T) {
			backend := memoryBackend(t)
			kv := server.New(ordered(backend, &settledStub{}), &tc.lessor, "", 0, "")

			resp, err := kv.Txn(t.Context(), acquireTxn(lockKey, tc.lease))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("answer %v, error %v; want the error %v", resp, err, tc.wantErr)
			}
			if kv := stored(t, backend, lockKey); (kv != nil) != (tc.wantErr == nil) {
				t.Errorf("the key in the storage is %v after the error %v", kv, err)
			}
		})
		t.Run(tc.name+"/proclaim", func(t *testing.T) {
			backend := memoryBackend(t)
			created, err := backend.Create(t.Context(), lockKey, []byte("first"), 0)
			if err != nil {
				t.Fatal(err)
			}
			kv := server.New(backend, &tc.lessor, "", 0, "")

			resp, err := kv.Txn(t.Context(), proclaimTxn(lockKey, created, tc.lease))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("answer %v, error %v; want the error %v", resp, err, tc.wantErr)
			}
			if kv := stored(t, backend, lockKey); (kv.ModRevision != created) != (tc.wantErr == nil) {
				t.Errorf("the key in the storage is %+v after the error %v", kv, err)
			}
		})
	}
}

// contendedBackend lets another writer in right before a conditional write
// of the transaction, as many times as it is told.
type contendedBackend struct {
	server.Backend
	other   func(ctx context.Context)
	times   int
	updates int
	deletes int
}

func (b *contendedBackend) interfere(ctx context.Context) {
	if b.times > 0 {
		b.times--
		b.other(ctx)
	}
}

func (b *contendedBackend) Update(ctx context.Context, key string, value []byte, revision, lease int64) (int64, *server.KeyValue, bool, error) {
	b.updates++
	b.interfere(ctx)
	return b.Backend.Update(ctx, key, value, revision, lease)
}

func (b *contendedBackend) Delete(ctx context.Context, key string, revision int64) (int64, *server.KeyValue, bool, error) {
	b.deletes++
	b.interfere(ctx)
	return b.Backend.Delete(ctx, key, revision)
}

// The key of a proclaim or a resign is written by somebody else between
// the read of the transaction and its write. The transaction is worked out
// anew. The key still has the create revision asked for: the write is made
// and the answer is a success at the revision of that write. The key was
// made anew meanwhile, with another create revision: the answer is a failed
// comparison and the key of the other writer stays. The key is written at
// every one of 5 attempts: the answer is Unavailable.
func TestTxnRetriesWhenKeyChangesUnderneath(t *testing.T) {
	rewrite := func(t *testing.T, storage server.Backend) func(context.Context) {
		return func(ctx context.Context) {
			kv := stored(t, storage, lockKey)
			if _, _, ok, err := storage.Update(ctx, lockKey, []byte("other"), kv.ModRevision, 0); err != nil || !ok {
				t.Errorf("the write of the other writer: ok %v, error %v", ok, err)
			}
		}
	}
	remake := func(t *testing.T, storage server.Backend) func(context.Context) {
		return func(ctx context.Context) {
			if _, _, ok, err := storage.Delete(ctx, lockKey, 0); err != nil || !ok {
				t.Errorf("the delete of the other writer: ok %v, error %v", ok, err)
			}
			if _, err := storage.Create(ctx, lockKey, []byte("other"), 0); err != nil {
				t.Errorf("the create of the other writer: %v", err)
			}
		}
	}
	cases := []struct {
		name  string
		txn   func(created int64) *etcdserverpb.TxnRequest
		other func(*testing.T, server.Backend) func(context.Context)
		times int
		// wantValue is the value of the key in the end; empty for no key.
		wantSucceeded bool
		wantValue     string
		wantWrites    int
	}{
		{name: "proclaim of a rewritten key", txn: func(c int64) *etcdserverpb.TxnRequest { return proclaimTxn(lockKey, c, 0) }, other: rewrite, times: 1, wantSucceeded: true, wantValue: "v", wantWrites: 2},
		{name: "proclaim of a key rewritten four times", txn: func(c int64) *etcdserverpb.TxnRequest { return proclaimTxn(lockKey, c, 0) }, other: rewrite, times: 4, wantSucceeded: true, wantValue: "v", wantWrites: 5},
		{name: "resign of a rewritten key", txn: func(c int64) *etcdserverpb.TxnRequest { return resignTxn(lockKey, c) }, other: rewrite, times: 1, wantSucceeded: true, wantValue: "", wantWrites: 2},
		{name: "proclaim of a key made anew", txn: func(c int64) *etcdserverpb.TxnRequest { return proclaimTxn(lockKey, c, 0) }, other: remake, times: 1, wantValue: "other", wantWrites: 1},
		{name: "resign of a key made anew", txn: func(c int64) *etcdserverpb.TxnRequest { return resignTxn(lockKey, c) }, other: remake, times: 1, wantValue: "other", wantWrites: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			storage := memoryBackend(t)
			created, err := storage.Create(t.Context(), lockKey, []byte("first"), 0)
			if err != nil {
				t.Fatal(err)
			}
			backend := &contendedBackend{Backend: storage, other: tc.other(t, storage), times: tc.times}
			kv := server.New(backend, &askedLessor{}, "", 0, "")

			resp, err := kv.Txn(t.Context(), tc.txn(created))
			if err != nil {
				t.Fatal(err)
			}
			if resp.Succeeded != tc.wantSucceeded || len(resp.Responses) != map[bool]int{true: 1, false: 0}[tc.wantSucceeded] {
				t.Errorf("succeeded %v with answers %v, want succeeded %v", resp.Succeeded, resp.Responses, tc.wantSucceeded)
			}
			if del := resp.Responses; backend.deletes > 0 && tc.wantSucceeded && del[0].GetResponseDeleteRange().GetDeleted() != 1 {
				t.Errorf("the answer of the delete is %v, want one key deleted", del[0])
			}
			if writes := backend.updates + backend.deletes; writes != tc.wantWrites {
				t.Errorf("%d writes were tried, want %d", writes, tc.wantWrites)
			}
			left := stored(t, storage, lockKey)
			if tc.wantValue == "" {
				if left != nil {
					t.Fatalf("the key is left as %+v, want it deleted", left)
				}
				return
			}
			if left == nil || string(left.Value) != tc.wantValue {
				t.Fatalf("the key is left as %+v, want the value %q", left, tc.wantValue)
			}
			if tc.wantSucceeded && (resp.Header.Revision != left.ModRevision || left.CreateRevision != created) {
				t.Errorf("header revision %d, key at mod revision %d with create revision %d; want the header at the write and the create revision %d", resp.Header.Revision, left.ModRevision, left.CreateRevision, created)
			}
		})
	}

	t.Run("a key rewritten at every attempt", func(t *testing.T) {
		storage := memoryBackend(t)
		created, err := storage.Create(t.Context(), lockKey, []byte("first"), 0)
		if err != nil {
			t.Fatal(err)
		}
		backend := &contendedBackend{Backend: storage, other: rewrite(t, storage), times: 100}
		kv := server.New(backend, &askedLessor{}, "", 0, "")

		resp, err := kv.Txn(t.Context(), proclaimTxn(lockKey, created, 0))
		if status.Code(err) != codes.Unavailable {
			t.Errorf("answer %v, error %v; want the code Unavailable", resp, err)
		}
		if backend.updates != 5 {
			t.Errorf("%d writes were tried, want 5", backend.updates)
		}
		if left := stored(t, storage, lockKey); string(left.Value) != "other" {
			t.Errorf("the key is left with the value %q, want the one of the other writer", left.Value)
		}
	})
}

// vanishingBackend shows a key of somebody else to a create and deletes
// it right after the create was refused, as many times as it is told.
type vanishingBackend struct {
	server.Backend
	times   int
	creates int
}

func (b *vanishingBackend) Create(ctx context.Context, key string, value []byte, lease int64) (int64, error) {
	b.creates++
	if b.times == 0 {
		return b.Backend.Create(ctx, key, value, lease)
	}
	b.times--
	if _, err := b.Backend.Create(ctx, key, []byte("other"), 0); err != nil {
		return 0, err
	}
	rev, err := b.Backend.Create(ctx, key, value, lease)
	if _, _, _, delErr := b.Backend.Delete(ctx, key, 0); delErr != nil {
		return 0, delErr
	}
	return rev, err
}

// The acquire of a mutex finds its key there, and the key is deleted before
// the transaction reads it. The client of the recipe takes the first key of
// that read without a look, so the answer is never a failed comparison with
// an empty read: the transaction is worked out anew and creates the key.
// When that happens at each of 5 attempts, the answer is Unavailable.
func TestTxnElseBranchNeverEmpty(t *testing.T) {
	for _, times := range []int{1, 4} {
		storage := memoryBackend(t)
		backend := &vanishingBackend{Backend: storage, times: times}
		kv := server.New(ordered(backend, &settledStub{}), &askedLessor{exists: true}, "", 0, "")

		resp, err := kv.Txn(t.Context(), acquireTxn(lockKey, sessionLease))
		if err != nil {
			t.Fatalf("the key vanished %d times: %v", times, err)
		}
		if !resp.Succeeded || len(resp.Responses) != 2 {
			t.Fatalf("the key vanished %d times: succeeded %v with answers %v, want a success with two answers", times, resp.Succeeded, resp.Responses)
		}
		left := stored(t, storage, lockKey)
		if left == nil || left.Lease != sessionLease || left.CreateRevision != resp.Header.Revision {
			t.Errorf("the key vanished %d times: the key is left as %+v, want it under the lease of the session with the create revision %d", times, left, resp.Header.Revision)
		}
		if backend.creates != times+1 {
			t.Errorf("the key vanished %d times: %d creates were tried, want %d", times, backend.creates, times+1)
		}
	}

	storage := memoryBackend(t)
	backend := &vanishingBackend{Backend: storage, times: 100}
	kv := server.New(ordered(backend, &settledStub{}), &askedLessor{exists: true}, "", 0, "")
	resp, err := kv.Txn(t.Context(), acquireTxn(lockKey, sessionLease))
	if status.Code(err) != codes.Unavailable {
		t.Errorf("the key vanished at every attempt: answer %v, error %v; want the code Unavailable", resp, err)
	}
	if backend.creates != 5 {
		t.Errorf("the key vanished at every attempt: %d creates were tried, want 5", backend.creates)
	}
}

// The transactions of kube-apiserver are run as before, ahead of the
// recipes: its create and its update write under a lease number of the old
// kind, which a recipe transaction refuses, and none of the four waits for
// the settled revision.
func TestKubernetesShapesKeepOldPath(t *testing.T) {
	const key, ttl = "/registry/events/default/web.1", 60
	modAt := func(revision int64) []*etcdserverpb.Compare {
		return []*etcdserverpb.Compare{{
			Key: []byte(key), Target: etcdserverpb.Compare_MOD, Result: etcdserverpb.Compare_EQUAL,
			TargetUnion: &etcdserverpb.Compare_ModRevision{ModRevision: revision},
		}}
	}
	backend := memoryBackend(t)
	settled := &settledStub{stands: true}
	kv := server.New(ordered(backend, settled), &askedLessor{}, "", 0, "")
	commit := func(what string, txn *etcdserverpb.TxnRequest) int64 {
		t.Helper()
		resp, err := kv.Txn(t.Context(), txn)
		if err != nil || !resp.Succeeded {
			t.Fatalf("%s: answer %v, error %v; want a success", what, resp, err)
		}
		return resp.Header.Revision
	}

	created := commit("create", &etcdserverpb.TxnRequest{Compare: modAt(0), Success: []*etcdserverpb.RequestOp{putOp(key, ttl)}})
	if left := stored(t, backend, key); left == nil || left.Lease != ttl || left.ModRevision != created {
		t.Fatalf("after the create the key is %+v, want it under the lease %d at the revision %d", left, ttl, created)
	}
	updated := commit("update", &etcdserverpb.TxnRequest{Compare: modAt(created), Success: []*etcdserverpb.RequestOp{putOp(key, ttl)}, Failure: []*etcdserverpb.RequestOp{getOp(key)}})
	if left := stored(t, backend, key); left == nil || left.Lease != ttl || left.ModRevision != updated || updated <= created {
		t.Fatalf("after the update the key is %+v, want it under the lease %d at the revision %d", left, ttl, updated)
	}
	commit("delete", &etcdserverpb.TxnRequest{Compare: modAt(updated), Success: resignTxn(key, 0).Success, Failure: []*etcdserverpb.RequestOp{getOp(key)}})
	if left := stored(t, backend, key); left != nil {
		t.Fatalf("after the delete the key is left as %+v", left)
	}
	commit("compact", compactTxn(0, "100"))
	if len(settled.waited) != 0 {
		t.Errorf("the transactions of kube-apiserver have waited for the settled revisions %v, want none", settled.waited)
	}
}

// The reads of a transaction are made at its revision. The key of an
// acquire is deleted while the answer waits for the settled revision: the
// answer still reads the key, as it was at the revision of the write. A
// transaction that compares the mod revision of a key fails its comparison
// at another mod revision and reads, where it holds, the key it has
// written.
func TestTxnReadsAtItsRevision(t *testing.T) {
	backend := memoryBackend(t)
	settled := &settledStub{}
	settled.onWait = func() {
		if _, _, deleted, err := backend.Delete(context.Background(), lockKey, 0); err != nil || !deleted {
			t.Errorf("the delete during the wait: deleted %v, error %v", deleted, err)
		}
	}
	kv := server.New(ordered(backend, settled), &askedLessor{exists: true}, "", 0, "")

	resp, err := kv.Txn(t.Context(), acquireTxn(lockKey, sessionLease))
	if err != nil || !resp.Succeeded {
		t.Fatalf("acquire: answer %v, error %v; want a success", resp, err)
	}
	oldest := resp.Responses[1].GetResponseRange()
	if len(oldest.Kvs) != 1 || string(oldest.Kvs[0].Key) != lockKey || oldest.Kvs[0].CreateRevision != resp.Header.Revision || oldest.Header.Revision != resp.Header.Revision {
		t.Errorf("the acquire at the revision %d has read %v, want its own key as it was written", resp.Header.Revision, oldest)
	}

	const key = "/config/leader"
	created, err := backend.Create(t.Context(), key, []byte("first"), 0)
	if err != nil {
		t.Fatal(err)
	}
	byMod := func(revision int64) *etcdserverpb.TxnRequest {
		return &etcdserverpb.TxnRequest{
			Compare: []*etcdserverpb.Compare{{
				Key: []byte(key), Target: etcdserverpb.Compare_MOD, Result: etcdserverpb.Compare_EQUAL,
				TargetUnion: &etcdserverpb.Compare_ModRevision{ModRevision: revision},
			}},
			Success: []*etcdserverpb.RequestOp{putOp(key, 0), getOp(key)},
		}
	}
	if resp, err := kv.Txn(t.Context(), byMod(created+1)); err != nil || resp.Succeeded || len(resp.Responses) != 0 {
		t.Errorf("a write at another mod revision: answer %v, error %v; want a failed comparison without answers", resp, err)
	}
	resp, err = kv.Txn(t.Context(), byMod(created))
	if err != nil || !resp.Succeeded || len(resp.Responses) != 2 {
		t.Fatalf("a write at the mod revision: answer %v, error %v; want a success with two answers", resp, err)
	}
	if read := resp.Responses[1].GetResponseRange().Kvs; len(read) != 1 || string(read[0].Value) != "v" || read[0].ModRevision != resp.Header.Revision || read[0].CreateRevision != created {
		t.Errorf("the write at the revision %d has read %v, want the key as it has written it", resp.Header.Revision, read)
	}
}
