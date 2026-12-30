package conformance

import (
	"context"
	"maps"
	"slices"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/kubernetes"
)

const (
	// shortLease is the time to live, in seconds, of a lease that is left
	// to end; heldLease of a lease that outlives its test.
	shortLease = 2
	heldLease  = 60
	// settleTime is how long a test waits for a delete that must not come.
	settleTime = 2 * time.Second
)

// grantFor returns a new lease of the time to live, in seconds.
func grantFor(ctx context.Context, t testing.TB, c *clientv3.Client, ttl int64) clientv3.LeaseID {
	t.Helper()
	lease, err := c.Grant(ctx, ttl)
	if err != nil {
		t.Fatalf("lease grant: %v", err)
	}
	return lease.ID
}

// putPlain writes the key with a plain put, under the lease when there is
// one, and returns the revision.
func putPlain(ctx context.Context, t testing.TB, c *clientv3.Client, key string, lease clientv3.LeaseID) int64 {
	t.Helper()
	var opts []clientv3.OpOption
	if lease != clientv3.NoLease {
		opts = append(opts, clientv3.WithLease(lease))
	}
	resp, err := c.Put(ctx, key, "value", opts...)
	if err != nil {
		t.Fatalf("put %s under lease %x: %v", key, lease, err)
	}
	return resp.Header.Revision
}

// wantDeletes waits for the delete events of exactly the keys, in any
// order: any other event fails the test.
func wantDeletes(t testing.TB, events *watchEvents, timeout time.Duration, keys ...string) {
	t.Helper()
	left := map[string]bool{}
	for _, key := range keys {
		left[key] = true
	}
	for len(left) > 0 {
		event := events.next(t, timeout)
		key := string(event.Kv.Key)
		if event.Type != clientv3.EventTypeDelete || !left[key] {
			t.Fatalf("event = %s of %s, want the DELETE of one of %q", event.Type, key, slices.Sorted(maps.Keys(left)))
		}
		delete(left, key)
	}
}

// wantStoredAt checks that the key is there as written at the revision.
func wantStoredAt(ctx context.Context, t testing.TB, c *clientv3.Client, key string, revision int64) {
	t.Helper()
	resp, err := c.Get(ctx, key)
	if err != nil {
		t.Fatalf("get %s: %v", key, err)
	}
	if len(resp.Kvs) != 1 || resp.Kvs[0].ModRevision != revision {
		t.Fatalf("key %s is %v, want it as written at the revision %d", key, resp.Kvs, revision)
	}
}

// wantNoKeys checks that no key of the prefix is there.
func wantNoKeys(ctx context.Context, t testing.TB, c *clientv3.Client, prefix string) {
	t.Helper()
	resp, err := c.Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithKeysOnly())
	if err != nil {
		t.Fatalf("get %s: %v", prefix, err)
	}
	if len(resp.Kvs) != 0 {
		t.Errorf("%d keys are left under %s, the first is %s; want none", len(resp.Kvs), prefix, resp.Kvs[0].Key)
	}
}

// Three keys are under a lease, and one under another: the revoke of the
// lease deletes its three keys, their watcher sees three deletes and
// nothing else, and the other key stays.
func TestRevokeDeletesKeys(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const prefix = "/locks/revoked/"
		const other = "/locks/other"
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()

		lease := grantFor(ctx, t, c, heldLease)
		putPlain(ctx, t, c, prefix+"a", lease)
		putPlain(ctx, t, c, prefix+"b", lease)
		putPlain(ctx, t, c, prefix+"c", lease)
		kept := putPlain(ctx, t, c, other, grantFor(ctx, t, c, heldLease))

		events := watchEvents{watch: c.Watch(ctx, "/locks/", clientv3.WithPrefix(), clientv3.WithRev(kept+1))}
		if _, err := c.Revoke(ctx, lease); err != nil {
			t.Fatalf("revoke: %v", err)
		}
		wantDeletes(t, &events, requestTimeout, prefix+"a", prefix+"b", prefix+"c")
		wantNoKeys(ctx, t, c, prefix)
		wantStoredAt(ctx, t, c, other, kept)
	})
}

// Two keys are under a lease of 2 seconds that nobody keeps alive: both
// are deleted, not earlier than the lease allows, and their watcher sees
// the two deletes.
func TestExpiryDeletesKeys(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const prefix = "/locks/expired/"
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()

		beforeGrant := time.Now()
		lease := grantFor(ctx, t, c, shortLease)
		putPlain(ctx, t, c, prefix+"a", lease)
		written := putPlain(ctx, t, c, prefix+"b", lease)

		events := watchEvents{watch: c.Watch(ctx, prefix, clientv3.WithPrefix(), clientv3.WithRev(written+1))}
		wantDeletes(t, &events, leaseExpiryTimeout, prefix+"a", prefix+"b")
		if lived := time.Since(beforeGrant); lived < shortLease*time.Second {
			t.Errorf("the keys lived %s, want at least the %d seconds of their lease", lived, shortLease)
		}
		wantNoKeys(ctx, t, c, prefix)
	})
}

// A key is under a lease of 2 seconds that is kept alive: it is there, as
// it was written, 5 seconds later, and its watcher has seen nothing.
func TestKeptAliveKeyOutlivesTTL(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const key = "/locks/held"
		const observeFor = 5 * time.Second
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()

		lease := grantFor(ctx, t, c, shortLease)
		alive, err := c.KeepAlive(ctx, lease)
		if err != nil {
			t.Fatalf("keep alive: %v", err)
		}
		written := putPlain(ctx, t, c, key, lease)
		watch := c.Watch(ctx, key, clientv3.WithRev(written+1))

		done := time.After(observeFor)
		for observing := true; observing; {
			select {
			case _, open := <-alive:
				if !open {
					t.Fatal("the keep alive has ended: the lease is gone")
				}
			case resp := <-watch:
				t.Fatalf("the key of a lease that is kept alive has got events: %v, error %v", resp.Events, resp.Err())
			case <-done:
				observing = false
			}
		}
		wantStoredAt(ctx, t, c, key, written)
	})
}

// A key under a lease of 2 seconds is written again under a second lease.
// The end of the first lease, seen by the delete of another key of it,
// leaves the key; the revoke of the second lease deletes it.
func TestPutMovesKeyToNewLease(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const key, witness = "/locks/moved", "/locks/witness"
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()

		first := grantFor(ctx, t, c, shortLease)
		second := grantFor(ctx, t, c, heldLease)
		putPlain(ctx, t, c, witness, first)
		putPlain(ctx, t, c, key, first)
		moved := putPlain(ctx, t, c, key, second)

		events := watchEvents{watch: c.Watch(ctx, "/locks/", clientv3.WithPrefix(), clientv3.WithRev(moved+1))}
		wantDeletes(t, &events, leaseExpiryTimeout, witness)
		time.Sleep(settleTime)
		wantStoredAt(ctx, t, c, key, moved)

		if _, err := c.Revoke(ctx, second); err != nil {
			t.Fatalf("revoke of the second lease: %v", err)
		}
		wantDeletes(t, &events, requestTimeout, key)
		wantNoKeys(ctx, t, c, "/locks/")
	})
}

// A key under a lease of 2 seconds is written again under no lease: the
// end of the lease, seen by the delete of another key of it, leaves the
// key.
func TestPutWithoutLeaseDetaches(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const key, witness = "/locks/freed", "/locks/witness"
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()

		lease := grantFor(ctx, t, c, shortLease)
		putPlain(ctx, t, c, witness, lease)
		putPlain(ctx, t, c, key, lease)
		freed := putPlain(ctx, t, c, key, clientv3.NoLease)

		events := watchEvents{watch: c.Watch(ctx, "/locks/", clientv3.WithPrefix(), clientv3.WithRev(freed+1))}
		wantDeletes(t, &events, leaseExpiryTimeout, witness)
		time.Sleep(settleTime)
		wantStoredAt(ctx, t, c, key, freed)
	})
}

// A write under a lease number nobody has granted, and under a lease that
// was revoked, is refused with ErrLeaseNotFound, whichever way it comes: a
// plain put of a new key and over a key, the create and the update of
// kube-apiserver. Nothing is written.
func TestPutUnknownLease(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const fresh = "/locks/unknown/new"
		const existing = "/locks/unknown/existing"
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()

		revoked := grantFor(ctx, t, c, heldLease)
		if _, err := c.Revoke(ctx, revoked); err != nil {
			t.Fatalf("revoke: %v", err)
		}
		written := putPlain(ctx, t, c, existing, clientv3.NoLease)

		leases := []struct {
			name string
			id   clientv3.LeaseID
		}{
			{"a number nobody has granted", 1<<30 + 777},
			{"a revoked lease", revoked},
		}
		for _, lease := range leases {
			writes := []struct {
				name  string
				write func() error
			}{
				{"put of a new key", func() error {
					_, err := c.Put(ctx, fresh, "value", clientv3.WithLease(lease.id))
					return err
				}},
				{"put over a key", func() error {
					_, err := c.Put(ctx, existing, "value", clientv3.WithLease(lease.id))
					return err
				}},
				{"create", func() error {
					_, err := apiserver(c).OptimisticPut(ctx, fresh, []byte("value"), 0, kubernetes.PutOptions{LeaseID: lease.id})
					return err
				}},
				{"update", func() error {
					_, err := apiserver(c).OptimisticPut(ctx, existing, []byte("value"), written, kubernetes.PutOptions{LeaseID: lease.id})
					return err
				}},
			}
			for _, w := range writes {
				if err := w.write(); err != rpctypes.ErrLeaseNotFound {
					t.Errorf("%s under %s: error %v, want %v", w.name, lease.name, err, rpctypes.ErrLeaseNotFound)
				}
			}
		}
		wantNoKeys(ctx, t, c, fresh)
		wantStoredAt(ctx, t, c, existing, written)
	})
}
