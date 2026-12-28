package ttl

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/client-go/util/workqueue"

	"github.com/k3s-io/kine/pkg/server"
)

var errListFailed = errors.New("list failed")

// fakeBackend implements just enough of server.Backend for Run: List fails
// listFailures times before returning an empty list, Watch records that it
// was called and returns channels the test controls.
type fakeBackend struct {
	server.Backend

	listFailures int32
	listCalls    atomic.Int32
	watchRev     atomic.Int64
	watchStarted chan struct{}
	events       chan server.EventBatch
	errs         chan error
	onDelete     func()
}

func (f *fakeBackend) List(ctx context.Context, key, end string, limit, revision int64, keysOnly bool) (int64, []*server.KeyValue, error) {
	f.listCalls.Add(1)
	if f.listFailures > 0 {
		f.listFailures--
		return 0, nil, errListFailed
	}
	return 0, nil, nil
}

func (f *fakeBackend) Watch(ctx context.Context, revision int64) server.WatchResult {
	f.watchRev.Store(revision)
	close(f.watchStarted)
	return server.WatchResult{Eventc: f.events, Errorc: f.errs}
}

func (f *fakeBackend) Delete(ctx context.Context, key string, revision int64) (int64, *server.KeyValue, bool, error) {
	f.onDelete()
	return 0, nil, false, nil
}

func newFakeBackend(listFailures int32) *fakeBackend {
	return &fakeBackend{
		listFailures: listFailures,
		watchStarted: make(chan struct{}),
		events:       make(chan server.EventBatch),
		errs:         make(chan error),
	}
}

// TestRunRetriesFailedSeed verifies that a transient seed failure is
// retried instead of permanently shutting down the TTL queue.
func TestRunRetriesFailedSeed(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	b := newFakeBackend(2)
	done := make(chan struct{})
	go func() {
		defer close(done)
		Run(ctx, b)
	}()

	select {
	case <-b.watchStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("seed was not retried; watch never started")
	}
	if calls := b.listCalls.Load(); calls != 3 {
		t.Fatalf("expected 3 list calls (1 initial + 2 retries), got %d", calls)
	}
	if rev := b.watchRev.Load(); rev != 1 {
		t.Fatalf("watch started at revision %d, want 1", rev)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after context cancel")
	}
}

// TestRunSeedRespectsContextCancel verifies that a pending retry is
// aborted on context cancel.
func TestRunSeedRespectsContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	b := newFakeBackend(1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		Run(ctx, b)
	}()

	// wait for the first attempt to fail, then cancel during the retry wait
	for b.listCalls.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	cancel()

	select {
	case <-b.watchStarted:
		t.Fatal("watch started despite context cancel")
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return promptly after context cancel")
	}
}

// TestSaveKeepsDeadlineOnSameRevision verifies that re-saving a key at the
// same modRevision - as a retried seed does - does not extend its lease
// deadline, while a newer modRevision does.
func TestSaveKeepsDeadlineOnSameRevision(t *testing.T) {
	var mu sync.RWMutex
	store := map[string]*entry{}

	kv := &server.KeyValue{Key: "/k", ModRevision: 10, Lease: 60}
	save(&mu, store, kv)
	first := store["/k"].expiredAt

	time.Sleep(10 * time.Millisecond)
	save(&mu, store, kv)
	if got := store["/k"].expiredAt; !got.Equal(first) {
		t.Fatalf("deadline moved on same modRevision: got %v, want %v", got, first)
	}

	save(&mu, store, &server.KeyValue{Key: "/k", ModRevision: 11, Lease: 60})
	if got := store["/k"].expiredAt; got.Equal(first) {
		t.Fatal("deadline not updated on newer modRevision")
	}
}

// TestHandleDoesNotRaceWithSave runs handle while save updates the same entry.
func TestHandleDoesNotRaceWithSave(t *testing.T) {
	var mu sync.RWMutex
	store := map[string]*entry{}
	queue := workqueue.NewTypedDelayingQueue[string]()
	defer queue.ShutDown()

	save(&mu, store, &server.KeyValue{Key: "/k", ModRevision: 1, Lease: 60})

	for rev := int64(2); rev < 100; rev++ {
		done := make(chan struct{})
		go func() {
			defer close(done)
			save(&mu, store, &server.KeyValue{Key: "/k", ModRevision: rev, Lease: 60})
		}()
		queue.Add("/k")
		handle(t.Context(), nil, &mu, queue, store)
		<-done
	}
}

// TestHandleKeepsEntryUpdatedDuringDelete verifies that handle does not forget
// the lease of a key which was updated during the delete.
func TestHandleKeepsEntryUpdatedDuringDelete(t *testing.T) {
	var mu sync.RWMutex
	store := map[string]*entry{}
	queue := workqueue.NewTypedDelayingQueue[string]()
	defer queue.ShutDown()

	save(&mu, store, &server.KeyValue{Key: "/k", ModRevision: 1, Lease: 0})
	queue.Add("/k")

	b := &fakeBackend{onDelete: func() {
		save(&mu, store, &server.KeyValue{Key: "/k", ModRevision: 2, Lease: 60})
	}}
	handle(t.Context(), b, &mu, queue, store)

	if e, ok := store["/k"]; !ok || e.modRevision != 2 {
		t.Fatalf("entry after delete: got %+v, want modRevision 2", e)
	}
}
