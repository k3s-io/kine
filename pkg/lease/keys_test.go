package lease

import (
	"context"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/k3s-io/kine/pkg/server"
)

// A key written again under another lease, or under none, is not a key of
// the lease any more: it stays when the lease ends. So does a key written
// again while the lessor deletes the keys.
func TestKeyWrittenAgainOutlivesLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inner := newStorage(t)
		storage := &faulty{Backend: inner}
		lessor := run(t, storage)
		ctx := t.Context()
		id, long := grant(t, lessor, 5), grant(t, lessor, 3600)
		for _, key := range []string{"/kept", "/moved", "/freed", "/freed-late", "/own"} {
			putUnder(t, inner, key, id)
		}
		putUnder(t, inner, "/ttl", 60)
		rewrite(ctx, t, inner, "/moved", long)
		rewrite(ctx, t, inner, "/freed", 0)
		rewrite(ctx, t, inner, "/kept", id)
		var once sync.Once
		free := func(key string) {
			if key == "/freed-late" {
				once.Do(func() { rewrite(ctx, t, inner, key, 0) })
			}
		}
		storage.before.Store(&free)

		time.Sleep(8 * time.Second)
		want(t, inner, false, "after the lease", record(id), "/kept", "/own")
		want(t, inner, true, "after the lease", "/moved", "/freed", "/freed-late", "/ttl")
	})
}

// A key under a lease that is not in the storage is deleted: of a lease
// another kine has ended, or written a moment after the end of its lease.
// A key of a live lease the lessor has not granted stays.
func TestKeyOfEndedLeaseIsDeleted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		storage := newStorage(t)
		lessor := run(t, storage)
		ended, live := grant(t, lessor, 3600), grant(t, New(storage), 3600)
		putUnder(t, storage, "/ended", ended)
		putUnder(t, storage, "/live", live)
		time.Sleep(3 * time.Second)

		endElsewhere(t, storage, ended)
		putUnder(t, storage, "/written-after", ended)
		time.Sleep(2500 * time.Millisecond)
		want(t, storage, false, "2.5 s after the end of the lease", "/ended", "/written-after")
		want(t, storage, true, "under a live lease", "/live", record(live))
	})
}

// The keys that are there when the lessor starts are followed too.
func TestKeysWrittenBeforeStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		storage := newStorage(t)
		granter := New(storage)
		ended, live := grant(t, granter, 3600), grant(t, granter, 5)
		putUnder(t, storage, "/ended", ended)
		putUnder(t, storage, "/live", live)
		endElsewhere(t, storage, ended)

		run(t, storage)
		start := time.Now()
		sleepUntil(t, start, 2500*time.Millisecond)
		want(t, storage, false, "2.5 s after the start", "/ended")
		want(t, storage, true, "2.5 s after the start", "/live")
		sleepUntil(t, start, 7500*time.Millisecond)
		want(t, storage, false, "after its lease", "/live")
	})
}

// lateRow is a storage shared by several kine at a moment when the row of
// a key has its revision and is not committed yet: the first list of all
// keys does not have it, though the revision of the list is above it.
type lateRow struct {
	server.Backend
	settled int64
	late    string
	listed  bool
}

func (s *lateRow) List(ctx context.Context, key, end string, limit, revision int64, keysOnly bool) (int64, []*server.KeyValue, error) {
	rev, kvs, err := s.Backend.List(ctx, key, end, limit, revision, keysOnly)
	if key == "" && !s.listed {
		s.listed = true
		kvs = slices.DeleteFunc(kvs, func(kv *server.KeyValue) bool { return kv.Key == s.late })
	}
	return rev, kvs, err
}

func (s *lateRow) SettledRevision(context.Context) (int64, error) { return s.settled, nil }
func (s *lateRow) StoredRevision(context.Context) (int64, error)  { return s.settled, nil }
func (s *lateRow) WaitSettled(context.Context, int64) error       { return nil }

// The lessor watches from the settled revision, not from the revision of
// its list: a key committed late below that one is not lost.
func TestKeyBelowListRevisionIsNotLost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		storage := newStorage(t)
		id := grant(t, New(storage), 5)
		settled, err := storage.CurrentRevision(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		putUnder(t, storage, "/late", id)
		putUnder(t, storage, "/above", 0)

		run(t, &lateRow{Backend: storage, settled: settled, late: "/late"})
		time.Sleep(8 * time.Second)
		want(t, storage, false, "after the lease", record(id), "/late")
	})
}

// grantedAfterList is a storage in which, right after one list of the
// leases was read, a lease is granted and a key is written under it.
type grantedAfterList struct {
	server.Backend
	t    *testing.T
	once sync.Once
}

func (s *grantedAfterList) List(ctx context.Context, key, end string, limit, revision int64, keysOnly bool) (int64, []*server.KeyValue, error) {
	rev, kvs, err := s.Backend.List(ctx, key, end, limit, revision, keysOnly)
	if key == recordPrefix {
		s.once.Do(func() {
			putUnder(s.t, s.Backend, "/new", grant(s.t, New(s.Backend), 3600))
			// the event of the key gets to the lessor
			time.Sleep(time.Millisecond)
		})
	}
	return rev, kvs, err
}

// A list of the leases says nothing about a key the lessor has seen only
// after it: the lease of the key may be younger than the list.
func TestKeyOfLeaseGrantedDuringListIsKept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		storage := newStorage(t)
		lessor := run(t, &grantedAfterList{Backend: storage, t: t})
		grant(t, lessor, 3600)
		time.Sleep(5 * time.Second)
		want(t, storage, true, "under its live lease", "/new")
	})
}
