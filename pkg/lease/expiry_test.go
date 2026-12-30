package lease

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/k3s-io/kine/pkg/server"
	"github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
)

// A lease that is not renewed lives its time to live and is ended within
// two seconds after it, with its keys: also one another kine has granted.
func TestUnrenewedLeaseEnds(t *testing.T) {
	for name, granter := range map[string]func(here *Lessor, storage server.Backend) *Lessor{
		"granted here":      func(here *Lessor, _ server.Backend) *Lessor { return here },
		"granted elsewhere": func(_ *Lessor, storage server.Backend) *Lessor { return New(storage) },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				storage := newStorage(t)
				lessor := run(t, storage)
				start := time.Now()
				id := grant(t, granter(lessor, storage), 5)
				putUnder(t, storage, "/a", id)

				sleepUntil(t, start, 5*time.Second-time.Millisecond)
				want(t, storage, true, "before 5 s", record(id), "/a")
				sleepUntil(t, start, 6500*time.Millisecond)
				want(t, storage, false, "1.5 s after the time to live", record(id), "/a")
			})
		})
	}
}

// A renewal the lessor has not made itself gives the lease its whole time
// to live again.
func TestLeaseRenewedElsewhereIsKept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		storage := newStorage(t)
		lessor := run(t, storage)
		start := time.Now()
		id := grant(t, lessor, 5)

		sleepUntil(t, start, 4500*time.Millisecond)
		renewElsewhere(t, storage, id)
		sleepUntil(t, start, 9500*time.Millisecond-time.Millisecond)
		want(t, storage, true, "5 s after the renewal", record(id))
		sleepUntil(t, start, 11*time.Second)
		want(t, storage, false, "6.5 s after the renewal", record(id))
	})
}

// The lease is renewed after the lessor has listed it and before the
// lessor deletes it: the delete asks for the revision that was listed and
// does not go through.
func TestRenewalDuringEndKeepsLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inner := newStorage(t)
		storage := &faulty{Backend: inner}
		lessor := run(t, storage)
		start := time.Now()
		id := grant(t, lessor, 5)
		var renewals atomic.Int32
		renew := func(key string) {
			if key == record(id) && renewals.Add(1) == 1 {
				renewElsewhere(t, inner, id)
			}
		}
		storage.before.Store(&renew)

		sleepUntil(t, start, 10*time.Second-time.Millisecond)
		if n := renewals.Load(); n != 1 {
			t.Fatalf("the lessor has tried to end the lease %d times in 10 s, want 1", n)
		}
		want(t, inner, true, "4 s after the renewal", record(id))
		sleepUntil(t, start, 13*time.Second)
		want(t, inner, false, "7 s after the renewal", record(id))
	})
}

// outageTest runs a lessor with a lease of 5 seconds on a storage that is
// in trouble from 3.5 s to 20.5 s.
func outageTest(t *testing.T, trouble func(storage *faulty, on bool), test func(t *testing.T, storage server.Backend, start time.Time, id int64)) {
	synctest.Test(t, func(t *testing.T) {
		inner := newStorage(t)
		storage := &faulty{Backend: inner}
		lessor := run(t, storage)
		start := time.Now()
		id := grant(t, lessor, 5)

		sleepUntil(t, start, 3500*time.Millisecond)
		trouble(storage, true)
		sleepUntil(t, start, 20500*time.Millisecond)
		want(t, inner, true, "in the outage", record(id))
		trouble(storage, false)
		test(t, inner, start, id)
	})
}

func down(storage *faulty, on bool) { storage.down.Store(on) }
func hung(storage *faulty, on bool) { storage.hung.Store(on) }

// The holder of a lease could not renew it while the storage was down, or
// silent: the lease is ended 5 seconds after the storage answers the
// lessor again, not at once.
func TestLeaseHasTimeForRenewalAfterOutage(t *testing.T) {
	for name, trouble := range map[string]func(*faulty, bool){"down": down, "hung": hung} {
		t.Run(name, func(t *testing.T) {
			outageTest(t, trouble, func(t *testing.T, storage server.Backend, start time.Time, id int64) {
				// answered again at 21 s when it was down, not later than at 31 s when it was hung
				sleepUntil(t, start, 26*time.Second-time.Millisecond)
				want(t, storage, true, "less than 5 s after the outage", record(id))
				sleepUntil(t, start, 37*time.Second)
				want(t, storage, false, "after the time for a renewal", record(id))
			})
		})
	}
}

func TestLeaseRenewedAfterOutageIsKept(t *testing.T) {
	outageTest(t, down, func(t *testing.T, storage server.Backend, start time.Time, id int64) {
		sleepUntil(t, start, 25*time.Second)
		renewElsewhere(t, storage, id)
		sleepUntil(t, start, 30*time.Second-time.Millisecond)
		want(t, storage, true, "less than 5 s after the renewal", record(id))
	})
}

// A renewal the storage has failed tells the lessor of an outage that no
// list of the leases has met.
func TestFailedRenewalCountsAsOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inner := newStorage(t)
		storage := &faulty{Backend: inner}
		lessor := run(t, storage)
		start := time.Now()
		id := grant(t, lessor, 5)

		sleepUntil(t, start, 4500*time.Millisecond)
		storage.failUpdate.Store(true)
		if _, err := lessor.Renew(t.Context(), id); err == nil {
			t.Fatal("renewal on a storage that fails writes: no error")
		}
		storage.failUpdate.Store(false)
		sleepUntil(t, start, 9500*time.Millisecond-time.Millisecond)
		want(t, inner, true, "less than 5 s after the failed renewal", record(id))
		sleepUntil(t, start, 12500*time.Millisecond)
		want(t, inner, false, "after the time for a renewal", record(id))
	})
}

// A record that holds no time to live is never ended, and its keys stay.
func TestRecordWithoutTTLIsKept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		storage := newStorage(t)
		run(t, storage)
		const id = 1 << 30
		putUnder(t, storage, record(id), 0)
		putUnder(t, storage, "/a", id)
		time.Sleep(time.Hour)
		want(t, storage, true, "after an hour", record(id), "/a")
	})
}

// broken is a storage whose first watch ends with an error.
type broken struct {
	server.Backend
	watches int
}

func (s *broken) Watch(ctx context.Context, revision int64) server.WatchResult {
	s.watches++
	if s.watches == 1 {
		failed := make(chan error, 1)
		failed <- server.ErrCompacted
		return server.WatchResult{Eventc: make(chan server.EventBatch), Errorc: failed}
	}
	return s.Backend.Watch(ctx, revision)
}

// After the end of its watch the lessor reads the keys again and goes on.
func TestWatchIsOpenedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inner := newStorage(t)
		lessor := run(t, &broken{Backend: inner})
		id := grant(t, lessor, 5)
		time.Sleep(3 * time.Second)
		putUnder(t, inner, "/a", id)
		time.Sleep(5 * time.Second)
		want(t, inner, false, "after the lease", record(id), "/a")
	})
}

// The storage is silent for less than the time a request may take, and
// then answers all at once: the holders could not renew meanwhile either.
func TestLeaseHasTimeForRenewalAfterShortSilence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inner := newStorage(t)
		storage := &faulty{Backend: inner}
		lessor := run(t, storage)
		start := time.Now()
		id := grant(t, lessor, 5)

		sleepUntil(t, start, 3500*time.Millisecond)
		storage.hung.Store(true)
		sleepUntil(t, start, 12*time.Second)
		storage.hung.Store(false)
		sleepUntil(t, start, 17*time.Second-time.Millisecond)
		want(t, inner, true, "less than 5 s after the silence", record(id))
		sleepUntil(t, start, 20*time.Second)
		want(t, inner, false, "after the time for a renewal", record(id))
	})
}

// The many keys of one ended lease, deleted one by one, neither hold up the
// end of another lease nor count as an outage.
func TestKeysOfOneLeaseDoNotHoldUpAnother(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inner := newStorage(t)
		storage := &faulty{Backend: inner}
		slow := func(key string) {
			if strings.HasPrefix(key, "/many/") {
				time.Sleep(10 * time.Millisecond)
			}
		}
		storage.before.Store(&slow)
		lessor := run(t, storage)
		start := time.Now()
		many := grant(t, lessor, 2)
		for i := range 3000 {
			putUnder(t, inner, fmt.Sprintf("/many/%d", i), many)
		}
		sleepUntil(t, start, 4*time.Second)
		other := grant(t, lessor, 5)

		sleepUntil(t, start, 11500*time.Millisecond)
		want(t, inner, false, "2.5 s after its time to live", record(other))
		sleepUntil(t, start, 2*time.Minute)
		want(t, inner, false, "in the end", "/many/0", "/many/2999")
	})
}

// shortPages is a storage whose full pages lack one entry, as those of a
// backend that drops an entry deleted meanwhile do.
type shortPages struct{ server.Backend }

func (s shortPages) List(ctx context.Context, key, end string, limit, revision int64, keysOnly bool) (int64, []*server.KeyValue, error) {
	rev, kvs, err := s.Backend.List(ctx, key, end, limit, revision, keysOnly)
	if len(kvs) == int(limit) {
		kvs = kvs[:len(kvs)-1]
	}
	return rev, kvs, err
}

// More leases than one request lists are all read, also from a storage
// whose pages are short.
func TestLeasesOfSeveralPages(t *testing.T) {
	for name, wrap := range map[string]func(server.Backend) server.Backend{
		"full pages":  func(storage server.Backend) server.Backend { return storage },
		"short pages": func(storage server.Backend) server.Backend { return shortPages{storage} },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				storage := newStorage(t)
				granter := New(storage)
				const granted = 2*listPageSize + 100
				for range granted {
					putUnder(t, storage, fmt.Sprintf("/key/%d", grant(t, granter, 3600)), 0)
				}
				lessor := run(t, wrap(storage))
				time.Sleep(1500 * time.Millisecond)
				lessor.mu.Lock()
				defer lessor.mu.Unlock()
				if len(lessor.leases) != granted {
					t.Errorf("the lessor has listed %d leases, want %d", len(lessor.leases), granted)
				}
			})
		})
	}
}

// A trouble that lasts while the leases are still listed gives the holders
// one time for renewals, not one at every tick: the other leases end.
func TestLastingTroubleDoesNotKeepOtherLeases(t *testing.T) {
	bad := "/bad"
	for name, trouble := range map[string]func(t *testing.T, storage *faulty, lessor *Lessor, held int64){
		"every list is slow": func(_ *testing.T, storage *faulty, _ *Lessor, _ int64) {
			storage.slowList.Store(int64(1500 * time.Millisecond))
		},
		"a key that cannot be deleted": func(_ *testing.T, storage *faulty, _ *Lessor, _ int64) {
			storage.failDelete.Store(&bad)
		},
		"a key whose delete is not answered": func(_ *testing.T, storage *faulty, _ *Lessor, _ int64) {
			storage.hangDelete.Store(&bad)
		},
		"a lease that cannot be ended": func(_ *testing.T, storage *faulty, _ *Lessor, held int64) {
			key := record(held)
			storage.failDelete.Store(&key)
		},
		"a lease whose delete is not answered": func(_ *testing.T, storage *faulty, _ *Lessor, held int64) {
			key := record(held)
			storage.hangDelete.Store(&key)
		},
		"a lease that cannot be renewed": func(t *testing.T, storage *faulty, lessor *Lessor, held int64) {
			storage.failUpdate.Store(true)
			ctx := t.Context()
			go func() {
				for {
					_, _ = lessor.Renew(ctx, held)
					select {
					case <-ctx.Done():
						return
					case <-time.After(500 * time.Millisecond):
					}
				}
			}()
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				inner := newStorage(t)
				storage := &faulty{Backend: inner}
				lessor := run(t, storage)
				start := time.Now()
				// its key is the bad one
				first := grant(t, lessor, 2)
				putUnder(t, inner, bad, first)
				putUnder(t, inner, "/good", first)
				trouble(t, storage, lessor, first)

				sleepUntil(t, start, 4*time.Second)
				other := grant(t, lessor, 5)
				putUnder(t, inner, "/other", other)
				// its 5 s, the 10 s of a request not answered, one time for
				// renewals, and the ticks
				sleepUntil(t, start, 4*time.Second+25*time.Second)
				want(t, inner, false, "after its time to live and one time for renewals", record(other), "/other")
			})
		})
	}
}

// A key that could not be deleted is tried again later, and the keys next
// to it go at once.
func TestKeyThatCouldNotBeDeletedIsTriedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inner := newStorage(t)
		storage := &faulty{Backend: inner}
		lessor := run(t, storage)
		bad := "/bad"
		storage.failDelete.Store(&bad)
		id := grant(t, lessor, 2)
		putUnder(t, inner, bad, id)
		putUnder(t, inner, "/good", id)

		time.Sleep(5 * time.Second)
		want(t, inner, false, "after the lease", record(id), "/good")
		want(t, inner, true, "while its delete fails", bad)
		storage.failDelete.Store(nil)
		time.Sleep(2 * time.Minute)
		want(t, inner, false, "after its delete works again", bad)
	})
}

// A lease whose delete fails is tried again after the time for a renewal,
// not at every tick.
func TestLeaseThatCouldNotBeEndedIsTriedAgainLater(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inner := newStorage(t)
		storage := &faulty{Backend: inner}
		lessor := run(t, storage)
		id := grant(t, lessor, 2)
		key := record(id)
		storage.failDelete.Store(&key)
		var tries atomic.Int32
		count := func(deleted string) {
			if deleted == key {
				tries.Add(1)
			}
		}
		storage.before.Store(&count)

		time.Sleep(30 * time.Second)
		if n := tries.Load(); n < 4 || n > 6 {
			t.Errorf("%d tries to end the lease in 30 s, want one every 5 s", n)
		}
		storage.failDelete.Store(nil)
		time.Sleep(6 * time.Second)
		want(t, inner, false, "after its delete works again", key)
	})
}

// While deletes are not answered a tick ends after the first of them: the
// leases are listed again before the rest.
func TestTickEndsAtDeleteNotAnswered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		storage := &faulty{Backend: newStorage(t)}
		lessor := run(t, storage)
		for range 6 {
			grant(t, lessor, 2)
		}
		hang := func(string) {
			select {
			case <-time.After(requestTimeout):
			case <-t.Context().Done():
			}
		}
		storage.before.Store(&hang)
		time.Sleep(4 * time.Second)
		storage.lists.Store(0)
		time.Sleep(12 * time.Second)
		if storage.lists.Load() == 0 {
			t.Error("the leases were not listed for 12 s")
		}
	})
}

// While the keys cannot be read the log says so once, not every second.
func TestFailedReadOfKeysIsLoggedOnce(t *testing.T) {
	hook := logtest.NewLocal(logrus.StandardLogger())
	defer logrus.StandardLogger().ReplaceHooks(logrus.LevelHooks{})
	synctest.Test(t, func(t *testing.T) {
		storage := &faulty{Backend: newStorage(t)}
		storage.down.Store(true)
		run(t, storage)
		time.Sleep(30 * time.Second)
		warnings := 0
		for _, entry := range hook.AllEntries() {
			if entry.Level == logrus.WarnLevel {
				warnings++
			}
		}
		if warnings != 1 {
			t.Errorf("%d warnings in 30 s of a storage that is down, want 1", warnings)
		}
	})
}
