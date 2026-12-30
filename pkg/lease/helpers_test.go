package lease

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/drivers/memory"
	"github.com/k3s-io/kine/pkg/server"
	"go.uber.org/goleak"
)

// The tests run on pkg/drivers/memory, in the virtual time of testing/synctest.

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func newStorage(t *testing.T) server.Backend {
	t.Helper()
	_, storage, err := memory.New(t.Context(), &sync.WaitGroup{}, &drivers.Config{DisableHealthKey: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := storage.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	return storage
}

// run starts a lessor on the storage and waits until it follows the events.
func run(t *testing.T, storage server.Backend) *Lessor {
	t.Helper()
	lessor := New(storage)
	go lessor.Run(t.Context())
	synctest.Wait()
	return lessor
}

// sleepUntil sleeps until the given time after start, and until the lessor
// has done all it can do by then.
func sleepUntil(t *testing.T, start time.Time, after time.Duration) {
	t.Helper()
	time.Sleep(time.Until(start.Add(after)))
	synctest.Wait()
}

func grant(t *testing.T, lessor *Lessor, ttl int64) int64 {
	t.Helper()
	id, err := lessor.Grant(t.Context(), ttl)
	if err != nil {
		t.Fatalf("grant: %v", err)
	}
	return id
}

// stored returns the key as it is in the storage, nil when it is not there.
func stored(t *testing.T, storage server.Backend, key string) *server.KeyValue {
	t.Helper()
	_, kv, err := storage.Get(t.Context(), key, 0, false)
	if err != nil {
		t.Fatalf("reading %s: %v", key, err)
	}
	return kv
}

// record is where a lease is stored. The format is shared with the kine of
// other versions on the same database.
func record(id int64) string {
	return fmt.Sprintf("/kine/leases/%d", id)
}

// want checks which of the keys are in the storage.
func want(t *testing.T, storage server.Backend, there bool, when string, keys ...string) {
	t.Helper()
	for _, key := range keys {
		if got := stored(t, storage, key) != nil; got != there {
			t.Errorf("%s: %s is there: %v, want %v", when, key, got, there)
		}
	}
}

// putUnder writes a new key under the lease number.
func putUnder(t *testing.T, storage server.Backend, key string, lease int64) {
	t.Helper()
	if _, err := storage.Create(t.Context(), key, []byte("value"), lease); err != nil {
		t.Fatalf("writing %s under the lease %d: %v", key, lease, err)
	}
}

// rewrite writes the key again under the lease number.
func rewrite(ctx context.Context, t *testing.T, storage server.Backend, key string, lease int64) {
	t.Helper()
	_, kv, err := storage.Get(ctx, key, 0, false)
	if err != nil || kv == nil {
		t.Fatalf("reading %s: %v, %v", key, kv, err)
	}
	if _, _, ok, err := storage.Update(ctx, key, kv.Value, kv.ModRevision, lease); err != nil || !ok {
		t.Fatalf("rewriting %s: written %v, error %v", key, ok, err)
	}
}

// renewElsewhere renews the lease the way another kine does.
func renewElsewhere(t *testing.T, storage server.Backend, id int64) {
	t.Helper()
	rewrite(t.Context(), t, storage, record(id), 0)
}

// endElsewhere ends the lease the way another kine does, and leaves its keys.
func endElsewhere(t *testing.T, storage server.Backend, id int64) {
	t.Helper()
	if _, _, ended, err := storage.Delete(t.Context(), record(id), 0); err != nil || !ended {
		t.Fatalf("ending the lease %d: ended %v, error %v", id, ended, err)
	}
}

var errDown = errors.New("storage is down")

// faulty is a storage that can be down, with all requests failing, or hung,
// with all requests waiting until it is not. It counts the requests, and
// runs before, when set, ahead of every delete.
type faulty struct {
	server.Backend
	down, hung atomic.Bool
	requests   atomic.Int32
	lists      atomic.Int32
	failUpdate atomic.Bool
	// slowList is how long every list takes, in nanoseconds.
	slowList atomic.Int64
	// failDelete and hangDelete name a key whose delete fails, or waits for
	// its context.
	failDelete, hangDelete atomic.Pointer[string]
	before                 atomic.Pointer[func(key string)]
}

func (s *faulty) ask(ctx context.Context) error {
	s.requests.Add(1)
	for s.hung.Load() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	if s.down.Load() {
		return errDown
	}
	return nil
}

func (s *faulty) List(ctx context.Context, key, end string, limit, revision int64, keysOnly bool) (int64, []*server.KeyValue, error) {
	s.lists.Add(1)
	if err := s.ask(ctx); err != nil {
		return 0, nil, err
	}
	select {
	case <-ctx.Done():
		return 0, nil, ctx.Err()
	case <-time.After(time.Duration(s.slowList.Load())):
	}
	return s.Backend.List(ctx, key, end, limit, revision, keysOnly)
}

func (s *faulty) Get(ctx context.Context, key string, revision int64, keysOnly bool) (int64, *server.KeyValue, error) {
	if err := s.ask(ctx); err != nil {
		return 0, nil, err
	}
	return s.Backend.Get(ctx, key, revision, keysOnly)
}

func (s *faulty) Create(ctx context.Context, key string, value []byte, lease int64) (int64, error) {
	if err := s.ask(ctx); err != nil {
		return 0, err
	}
	return s.Backend.Create(ctx, key, value, lease)
}

func (s *faulty) Update(ctx context.Context, key string, value []byte, revision, lease int64) (int64, *server.KeyValue, bool, error) {
	if err := s.ask(ctx); err != nil {
		return 0, nil, false, err
	}
	if s.failUpdate.Load() {
		return 0, nil, false, errDown
	}
	return s.Backend.Update(ctx, key, value, revision, lease)
}

func (s *faulty) Delete(ctx context.Context, key string, revision int64) (int64, *server.KeyValue, bool, error) {
	if err := s.ask(ctx); err != nil {
		return 0, nil, false, err
	}
	if before := s.before.Load(); before != nil {
		(*before)(key)
	}
	if bad := s.failDelete.Load(); bad != nil && *bad == key {
		return 0, nil, false, errDown
	}
	if bad := s.hangDelete.Load(); bad != nil && *bad == key {
		<-ctx.Done()
		return 0, nil, false, ctx.Err()
	}
	return s.Backend.Delete(ctx, key, revision)
}
