package server_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/k3s-io/kine/pkg/server"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

// A read sorted or filtered by create revision is the read of the queue of
// a mutex: the client opens its watch from the revision of the answer. It
// waits until the settled revision has reached the highest revision of the
// storage, so that it has every write answered before it, and is answered
// at the settled revision, with that revision in the header: a row the
// storage shows above it, written meanwhile, is left out, since a row below
// it may still appear. A plain read, a sorted read at a revision asked for
// or over all keys, and a sorted read on a backend that does not order its
// revisions wait for nothing and are answered as before.
func TestSortedRangeReadsAtSettledRevision(t *testing.T) {
	sorted := func(revision int64) *etcdserverpb.RangeRequest {
		r := oldestRange(lockPrefix)
		r.Limit, r.Revision = 0, revision
		return r
	}
	const last = 4 // the revision of the third key, after the record of the lease
	filtered := &etcdserverpb.RangeRequest{Key: []byte(lockPrefix), RangeEnd: []byte("/lock0"), MaxCreateRevision: last + 1}
	plain := &etcdserverpb.RangeRequest{Key: []byte(lockPrefix), RangeEnd: []byte("/lock0")}
	allSorted := &etcdserverpb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{0}, SortTarget: etcdserverpb.RangeRequest_CREATE, SortOrder: etcdserverpb.RangeRequest_ASCEND}
	queue := []string{"/lock/a", "/lock/b", "/lock/c"}
	cases := []struct {
		name       string
		ordered    bool
		request    *etcdserverpb.RangeRequest
		wantKeys   []string
		wantWaited []int64
	}{
		{"sorted", true, sorted(0), queue, []int64{last}},
		{"filtered", true, filtered, queue, []int64{last}},
		{"plain", true, plain, queue, nil},
		{"sorted at a revision", true, sorted(last), queue, nil},
		{"sorted without an order of revisions", false, sorted(0), queue, nil},
		{"sorted over all keys", true, allSorted, append([]string{leaseRecord}, queue...), nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			storage := memoryBackend(t)
			for _, key := range queue {
				if _, err := storage.Create(t.Context(), key, nil, 0); err != nil {
					t.Fatal(err)
				}
			}
			// the poll comes to the revision waited for, and a key is
			// written right after it
			settled := &settledStub{settled: last - 1, stored: last}
			settled.onWait = func() {
				settled.settled = last
				if _, err := storage.Create(context.Background(), "/lock/d", nil, 0); err != nil {
					t.Error(err)
				}
			}
			backend := storage
			if tc.ordered {
				backend = ordered(storage, settled)
			}
			kv := server.New(backend, &askedLessor{}, "", 0, "")

			resp, err := kv.Range(t.Context(), tc.request)
			if err != nil {
				t.Fatal(err)
			}
			var keys []string
			for _, kv := range resp.Kvs {
				keys = append(keys, string(kv.Key))
			}
			if !slices.Equal(keys, tc.wantKeys) || resp.Count != int64(len(tc.wantKeys)) {
				t.Errorf("keys %v, count %d; want %v", keys, resp.Count, tc.wantKeys)
			}
			if resp.Header.Revision != last {
				t.Errorf("header revision %d, want %d", resp.Header.Revision, last)
			}
			if !slices.Equal(settled.waited, tc.wantWaited) {
				t.Errorf("the read has waited for the settled revisions %v, want %v", settled.waited, tc.wantWaited)
			}
		})
	}
}

// staleBackend is the storage as a kine that has not looked at it for a
// while remembers it: its current revision is the one of the last look.
type staleBackend struct {
	server.Backend
	remembered int64
}

func (b *staleBackend) CurrentRevision(context.Context) (int64, error) {
	return b.remembered, nil
}

// Two kine on one storage: a key was written through the other one a moment
// ago and this kine has not seen its row, so the highest revision it
// remembers is below it. The read of the queue of a mutex through this kine
// asks the storage itself for its highest revision, waits until the settled
// revision has reached it and has the key: a client that wrote its key
// through one kine and reads the queue through the other finds its rival.
func TestSortedRangeAsksStorageForHighestRevision(t *testing.T) {
	const last = 4 // the key written through the other kine
	storage := memoryBackend(t)
	for _, key := range []string{"/lock/a", "/lock/b", "/lock/c"} {
		if _, err := storage.Create(t.Context(), key, nil, 0); err != nil {
			t.Fatal(err)
		}
	}
	// the poll of this kine comes to whatever revision it is made to wait for
	settled := &settledStub{settled: last - 1, stored: last}
	settled.onWait = func() {
		settled.mu.Lock()
		defer settled.mu.Unlock()
		settled.settled = max(settled.settled, settled.waited[len(settled.waited)-1])
	}
	kv := server.New(ordered(&staleBackend{Backend: storage, remembered: last - 1}, settled), &askedLessor{}, "", 0, "")

	r := oldestRange(lockPrefix)
	r.Limit = 0
	resp, err := kv.Range(t.Context(), r)
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for _, kv := range resp.Kvs {
		keys = append(keys, string(kv.Key))
	}
	if want := []string{"/lock/a", "/lock/b", "/lock/c"}; !slices.Equal(keys, want) {
		t.Errorf("keys %v, want %v", keys, want)
	}
	if resp.Header.Revision != last {
		t.Errorf("header revision %d, want %d", resp.Header.Revision, last)
	}
	if !slices.Equal(settled.waited, []int64{last}) {
		t.Errorf("the read has waited for the settled revisions %v, want [%d]", settled.waited, last)
	}
}

// The storage does not tell its highest revision. The read of the queue of a
// mutex fails with that error: it does not wait for some other revision, and
// does not answer with a queue that may lack a rival.
func TestSortedRangeFailsWithoutHighestRevision(t *testing.T) {
	down := errors.New("storage is down")
	settled := &settledStub{settled: 1, storedErr: down}
	kv := server.New(ordered(memoryBackend(t), settled), &askedLessor{}, "", 0, "")

	resp, err := kv.Range(t.Context(), oldestRange(lockPrefix))
	if !errors.Is(err, down) {
		t.Errorf("answer %v, error %v; want the error %v", resp, err, down)
	}
	if len(settled.waited) != 0 {
		t.Errorf("the read has waited for the settled revisions %v, want no wait", settled.waited)
	}
}
