package lease

import (
	"context"
	"errors"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/k3s-io/kine/pkg/server"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The record of a lease is its time to live under /kine/leases/<number>,
// and the number fits the 32 bit lease column of the SQL storage.
func TestGrantStoresRecord(t *testing.T) {
	storage := newStorage(t)
	id := grant(t, New(storage), 60)
	if id < 1<<30 || id > math.MaxInt32 {
		t.Errorf("lease number %d, want one from 1<<30 to 1<<31 - 1", id)
	}
	kv := stored(t, storage, record(id))
	if kv == nil || string(kv.Value) != "60" || kv.Lease != 0 {
		t.Errorf("record of the lease = %+v, want the value 60 under no lease", kv)
	}
}

func TestGrantChecksTTL(t *testing.T) {
	lessor := New(newStorage(t))
	for ttl, want := range map[int64]codes.Code{
		1: codes.OK, 1<<30 - 1: codes.OK, 1 << 30: codes.OutOfRange,
	} {
		if _, err := lessor.Grant(t.Context(), ttl); status.Code(err) != want {
			t.Errorf("grant for %d seconds: error %v, want the code %v", ttl, err, want)
		}
	}
}

// taken is a storage in which the first lease numbers tried are in use.
type taken struct {
	server.Backend
	left int
}

func (s *taken) Create(ctx context.Context, key string, value []byte, lease int64) (int64, error) {
	if s.left > 0 {
		s.left--
		return 0, server.ErrKeyExists
	}
	return s.Backend.Create(ctx, key, value, lease)
}

func TestGrantTriesAnotherNumberWhenOneIsTaken(t *testing.T) {
	storage := newStorage(t)
	if _, err := New(&taken{Backend: storage, left: 9}).Grant(t.Context(), 60); err != nil {
		t.Errorf("grant with 9 numbers taken: %v", err)
	}
	if _, err := New(&taken{Backend: storage, left: 10}).Grant(t.Context(), 60); status.Code(err) != codes.Unavailable {
		t.Errorf("grant with 10 numbers taken: error %v, want the code Unavailable", err)
	}
}

// The lessor counts the leases it has listed last.
func TestGrantRefusedAtLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lessor := run(t, newStorage(t))
		lessor.limit = 2
		first := grant(t, lessor, 60)
		grant(t, lessor, 60)
		time.Sleep(1500 * time.Millisecond)
		if _, err := lessor.Grant(t.Context(), 60); status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("grant at the limit: error %v, want the code ResourceExhausted", err)
		}
		if err := lessor.Revoke(t.Context(), first); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		if _, err := lessor.Grant(t.Context(), 60); err != nil {
			t.Errorf("grant below the limit: %v", err)
		}
	})
}

func TestRenew(t *testing.T) {
	storage := newStorage(t)
	lessor := New(storage)
	ctx := t.Context()

	id := grant(t, lessor, 60)
	granted := stored(t, storage, record(id))
	if ttl, err := lessor.Renew(ctx, id); ttl != 60 || err != nil {
		t.Errorf("renewal = %d, %v, want 60", ttl, err)
	}
	if renewed := stored(t, storage, record(id)); renewed.ModRevision <= granted.ModRevision || string(renewed.Value) != "60" {
		t.Errorf("record after the renewal = %+v, want the value 60 at a revision above %d", renewed, granted.ModRevision)
	}

	// 60 is a legacy lease number: the time to live of one key
	for _, missing := range []int64{60, id + 1} {
		if ttl, err := lessor.Renew(ctx, missing); ttl != 0 || err != nil {
			t.Errorf("renewal of the lease %d that is not there = %d, %v, want 0", missing, ttl, err)
		}
	}

	putUnder(t, storage, record(id+2), 0)
	if ttl, err := lessor.Renew(ctx, id+2); ttl != 0 || err == nil {
		t.Errorf("renewal of a record without a time to live = %d, %v, want an error", ttl, err)
	}
}

// A renewal that races with the end of the lease does not bring it back.
func TestRenewDoesNotBringEndedLeaseBack(t *testing.T) {
	inner := newStorage(t)
	storage := &endedBeforeUpdate{Backend: inner}
	lessor := New(storage)
	id := grant(t, lessor, 60)
	if ttl, err := lessor.Renew(t.Context(), id); ttl != 0 || err != nil {
		t.Errorf("renewal = %d, %v, want 0: the lease has ended", ttl, err)
	}
	want(t, inner, false, "after the renewal", record(id))
}

type endedBeforeUpdate struct{ server.Backend }

func (s *endedBeforeUpdate) Update(ctx context.Context, key string, value []byte, revision, lease int64) (int64, *server.KeyValue, bool, error) {
	if _, _, _, err := s.Backend.Delete(ctx, key, 0); err != nil {
		return 0, nil, false, err
	}
	return s.Backend.Update(ctx, key, value, revision, lease)
}

func TestRevoke(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		storage := newStorage(t)
		lessor := run(t, storage)
		ctx := t.Context()
		id := grant(t, lessor, 60)
		other := grant(t, lessor, 60)
		putUnder(t, storage, "/a", id)
		putUnder(t, storage, "/b", id)
		putUnder(t, storage, "/other", other)
		synctest.Wait()

		if err := lessor.Revoke(ctx, id); err != nil {
			t.Fatalf("revoke: %v", err)
		}
		want(t, storage, false, "after the revoke", record(id), "/a", "/b")
		want(t, storage, true, "after the revoke of another lease", record(other), "/other")
		for _, missing := range []int64{id, 60} {
			if err := lessor.Revoke(ctx, missing); !errors.Is(err, server.ErrLeaseNotFound) {
				t.Errorf("revoke of the lease %d that is not there: %v, want %v", missing, err, server.ErrLeaseNotFound)
			}
		}
	})
}

// lagging is a storage whose watch brings no event from hold to release,
// the way the events of a kine wait while its poll stands on a gap.
type lagging struct {
	server.Backend
	held     chan struct{}
	released chan struct{}
}

func (s *lagging) Watch(ctx context.Context, revision int64) server.WatchResult {
	result := s.Backend.Watch(ctx, revision)
	events, seen := result.Eventc, make(chan server.EventBatch)
	go func() {
		defer close(seen)
		for batch := range events {
			select {
			case <-s.held:
				select {
				case <-s.released:
				case <-ctx.Done():
					return
				}
			default:
			}
			select {
			case seen <- batch:
			case <-ctx.Done():
				return
			}
		}
	}()
	result.Eventc = seen
	return result
}

// A key was written under the lease through another kine, and its event
// has not come when the lease is revoked. The revoke answers after the
// event has come and the key is deleted.
func TestRevokeAnswersAfterKeysOfLateEventsAreDeleted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inner := newStorage(t)
		storage := &lagging{Backend: inner, held: make(chan struct{}), released: make(chan struct{})}
		lessor := run(t, storage)
		id := grant(t, lessor, 60)
		synctest.Wait()
		close(storage.held)
		putUnder(t, inner, "/late", id)

		answer := make(chan error, 1)
		go func() { answer <- lessor.Revoke(t.Context(), id) }()
		synctest.Wait()
		select {
		case err := <-answer:
			t.Fatalf("revoke has answered %v before the event of the key came", err)
		default:
		}

		close(storage.released)
		synctest.Wait()
		select {
		case err := <-answer:
			if err != nil {
				t.Errorf("revoke: %v", err)
			}
		default:
			t.Fatal("revoke has not answered after the events have come")
		}
		want(t, inner, false, "when the revoke has answered", record(id), "/late")
	})
}

// The caller of a revoke gives up before the events have come: it gets the
// error of its context, the lease is ended, and the key goes when its event
// comes.
func TestRevokeGivenUpByCaller(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inner := newStorage(t)
		storage := &lagging{Backend: inner, held: make(chan struct{}), released: make(chan struct{})}
		lessor := run(t, storage)
		id := grant(t, lessor, 60)
		synctest.Wait()
		close(storage.held)
		putUnder(t, inner, "/late", id)

		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		if err := lessor.Revoke(ctx, id); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("revoke: %v, want %v", err, context.DeadlineExceeded)
		}
		want(t, inner, false, "after the revoke", record(id))
		want(t, inner, true, "before its event has come", "/late")
		close(storage.released)
		time.Sleep(2 * time.Second)
		want(t, inner, false, "after its event has come", "/late")
	})
}

// A lease another kine has ended a moment ago is not there: the answer is
// read from the storage.
func TestExists(t *testing.T) {
	storage := newStorage(t)
	lessor := New(storage)
	id := grant(t, lessor, 60)
	for lease, want := range map[int64]bool{id: true, id + 1: false, 60: false} {
		if got, err := lessor.Exists(t.Context(), lease); got != want || err != nil {
			t.Errorf("Exists(%d) = %v, %v, want %v", lease, got, err, want)
		}
	}
	endElsewhere(t, storage, id)
	if got, err := lessor.Exists(t.Context(), id); got || err != nil {
		t.Errorf("Exists of a lease ended elsewhere = %v, %v, want false", got, err)
	}
	down := &faulty{Backend: storage}
	down.down.Store(true)
	if _, err := New(down).Exists(t.Context(), id); !errors.Is(err, errDown) {
		t.Errorf("Exists on a storage that is down: %v, want %v", err, errDown)
	}
}

// An idle kine asks the storage nothing; with a lease it lists the leases
// every second.
func TestRequestsPerSecond(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		storage := &faulty{Backend: newStorage(t)}
		lessor := run(t, storage)
		time.Sleep(1500 * time.Millisecond)
		storage.requests.Store(0)
		time.Sleep(time.Minute)
		if n := storage.requests.Load(); n != 0 {
			t.Errorf("%d requests in a minute without leases, want none", n)
		}

		grant(t, lessor, 3600)
		storage.requests.Store(0)
		storage.lists.Store(0)
		time.Sleep(time.Minute)
		if requests, lists := storage.requests.Load(), storage.lists.Load(); requests != lists || lists < 59 || lists > 61 {
			t.Errorf("%d requests in a minute with a lease, %d of them lists, want one list a second", requests, lists)
		}
	})
}

func TestRecordID(t *testing.T) {
	for key, want := range map[string]int64{
		"/kine/leases/1073741824":  1 << 30,
		"/kine/leases/60":          0, // a legacy lease number
		"/kine/leases/+1073741824": 0,
		"/kine/leases/01073741824": 0,
		"/kine/leases/":            0,
		"/registry/1073741824":     0,
	} {
		if id, ok := recordID(key); id != want || ok != (want != 0) {
			t.Errorf("recordID(%q) = %d, %v, want %d", key, id, ok, want)
		}
	}
}

// refusedOnce is a storage that does not delete a key at the first try,
// though the key is at the revision asked for.
type refusedOnce struct {
	server.Backend
	key     string
	refused bool
}

func (s *refusedOnce) Delete(ctx context.Context, key string, revision int64) (int64, *server.KeyValue, bool, error) {
	if key == s.key && !s.refused {
		s.refused = true
		rev, kv, err := s.Get(ctx, key, 0, false)
		return rev, kv, false, err
	}
	return s.Backend.Delete(ctx, key, revision)
}

// A revoke does not answer while a key of the lease is there.
func TestRevokeTriesRefusedDeleteAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		storage := &refusedOnce{Backend: newStorage(t), key: "/a"}
		lessor := run(t, storage)
		id := grant(t, lessor, 60)
		putUnder(t, storage, "/a", id)
		synctest.Wait()
		if err := lessor.Revoke(t.Context(), id); err != nil {
			t.Fatal(err)
		}
		want(t, storage, false, "after the revoke", "/a")
	})
}
