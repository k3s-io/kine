package conformance

import (
	"context"
	"sync"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A hundred grants, half of them one after another and half at once, give a
// hundred different lease numbers.
func TestGrantUniqueIDs(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const inRow, atOnce = 50, 50
		ctx := requestContext(t)

		type granted struct {
			id  clientv3.LeaseID
			err error
		}
		results := make(chan granted, inRow+atOnce)
		grantOne := func() {
			lease, err := c.Grant(ctx, 60)
			if err != nil {
				results <- granted{err: err}
				return
			}
			results <- granted{id: lease.ID}
		}
		for range inRow {
			grantOne()
		}
		var wg sync.WaitGroup
		for range atOnce {
			wg.Go(grantOne)
		}
		wg.Wait()
		close(results)

		ids := map[clientv3.LeaseID]bool{}
		for result := range results {
			if result.err != nil {
				t.Fatalf("lease grant: %v", result.err)
			}
			if result.id == clientv3.NoLease {
				t.Fatal("lease grant returned the number 0, which means no lease")
			}
			ids[result.id] = true
		}
		if len(ids) != inRow+atOnce {
			t.Errorf("%d grants gave %d different lease numbers, want %d", inRow+atOnce, len(ids), inRow+atOnce)
		}
	})
}

// A lease of 2 seconds that is kept alive is still there after 5 seconds:
// every answer of the keep alive carries its number and a time to live above
// zero.
func TestKeepAliveExtends(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const ttl = 2
		const observeFor = 5 * time.Second
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()

		lease, err := c.Grant(ctx, ttl)
		if err != nil {
			t.Fatalf("lease grant: %v", err)
		}
		if lease.TTL != ttl {
			t.Fatalf("lease granted for %d seconds, want %d", lease.TTL, ttl)
		}
		kept, err := c.KeepAlive(ctx, lease.ID)
		if err != nil {
			t.Fatalf("keep alive: %v", err)
		}

		answers := 0
		for done := time.After(observeFor); done != nil; {
			select {
			case answer, open := <-kept:
				if !open {
					t.Fatalf("keep alive channel closed after %d answers", answers)
				}
				if answer.ID != lease.ID || answer.TTL != ttl {
					t.Fatalf("keep alive answer: lease %x with a time to live of %d, want the lease %x with %d", answer.ID, answer.TTL, lease.ID, ttl)
				}
				answers++
			case <-done:
				done = nil
			}
		}
		// the client renews every third of the time to live
		if answers < 3 {
			t.Errorf("%d keep alive answers in %s, want at least 3", answers, observeFor)
		}
		last, err := c.KeepAliveOnce(ctx, lease.ID)
		if err != nil || last.TTL != ttl {
			t.Errorf("keep alive after %s: answer %v, error %v, want a time to live of %d", observeFor, last, err, ttl)
		}
	})
}

// The keep alive of a lease that was never granted is answered with a time
// to live of 0, and the client closes its keep alive channel.
func TestKeepAliveUnknownLeaseReturnsZeroTTL(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		ctx := requestContext(t)
		leases := etcdserverpb.NewLeaseClient(c.ActiveConnection())

		// 60 is what kine used to give for a lease of 60 seconds
		for _, id := range []int64{60, 1<<30 + 12345} {
			alive, err := leases.LeaseKeepAlive(ctx)
			if err != nil {
				t.Fatalf("keep alive: %v", err)
			}
			if err := alive.Send(&etcdserverpb.LeaseKeepAliveRequest{ID: id}); err != nil {
				t.Fatalf("keep alive of the lease %d: %v", id, err)
			}
			answer, err := alive.Recv()
			if err != nil {
				t.Fatalf("keep alive of the lease %d: %v", id, err)
			}
			if answer.ID != id || answer.TTL != 0 {
				t.Errorf("keep alive of the lease %d: lease %d with a time to live of %d, want the lease %d with 0", id, answer.ID, answer.TTL, id)
			}

			kept, err := c.KeepAlive(ctx, clientv3.LeaseID(id))
			if err != nil {
				t.Fatalf("keep alive of the lease %d by the client: %v", id, err)
			}
			select {
			case answer, open := <-kept:
				if open {
					t.Errorf("client got the keep alive answer %v of the lease %d, want its channel closed", answer, id)
				}
			case <-ctx.Done():
				t.Errorf("client did not close the keep alive channel of the lease %d", id)
			}
		}
	})
}

// The revoke of a lease that was never granted, and the second revoke of a
// granted one, fail with ErrLeaseNotFound.
func TestRevokeUnknownLease(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		ctx := requestContext(t)

		// 60 is what kine used to give for a lease of 60 seconds
		for _, id := range []clientv3.LeaseID{60, 1<<30 + 12345} {
			if _, err := c.Revoke(ctx, id); err != rpctypes.ErrLeaseNotFound {
				t.Errorf("revoke of the lease %d that was never granted: error %v, want %v", id, err, rpctypes.ErrLeaseNotFound)
			}
		}

		lease, err := c.Grant(ctx, 60)
		if err != nil {
			t.Fatalf("lease grant: %v", err)
		}
		if _, err := c.Revoke(ctx, lease.ID); err != nil {
			t.Fatalf("revoke of the granted lease: %v", err)
		}
		if _, err := c.Revoke(ctx, lease.ID); err != rpctypes.ErrLeaseNotFound {
			t.Errorf("second revoke of the lease: error %v, want %v", err, rpctypes.ErrLeaseNotFound)
		}
		if answer, err := c.KeepAliveOnce(ctx, lease.ID); err != rpctypes.ErrLeaseNotFound {
			t.Errorf("keep alive of the revoked lease: answer %v, error %v, want %v", answer, err, rpctypes.ErrLeaseNotFound)
		}
	})
}

// unrenewed is a lease that nobody keeps alive.
type unrenewed struct {
	id clientv3.LeaseID
	// asked is the time just before the grant was asked for: the lease has
	// not started earlier.
	asked time.Time
}

const (
	unrenewedTTL = 2 * time.Second
	// endProbes leases, asked one every endProbeEvery, cover 15 seconds.
	endProbes     = 30
	endProbeEvery = 500 * time.Millisecond
)

// grantUnrenewed grants the leases of 2 seconds that awaitEnd asks for.
func grantUnrenewed(t testing.TB, c *clientv3.Client) []unrenewed {
	t.Helper()
	leases := make([]unrenewed, endProbes)
	for i := range leases {
		ctx, cancel := context.WithTimeout(t.Context(), requestTimeout)
		leases[i].asked = time.Now()
		lease, err := c.Grant(ctx, int64(unrenewedTTL/time.Second))
		cancel()
		if err != nil {
			t.Fatalf("lease grant: %v", err)
		}
		leases[i].id = lease.ID
	}
	return leases
}

// awaitEnd returns when one of the leases has ended. The only question a
// client has is a keep alive, and it renews the lease it asks about. So
// every lease is asked about once: one lease every half a second, for 15
// seconds. A lease that has ended earlier than its time to live after its
// grant, and no lease ended in 15 seconds, fail the test.
func awaitEnd(t testing.TB, c *clientv3.Client, leases []unrenewed) {
	t.Helper()
	start := time.Now()
	for i, lease := range leases {
		time.Sleep(time.Until(start.Add(time.Duration(i+1) * endProbeEvery)))
		ctx, cancel := context.WithTimeout(t.Context(), requestTimeout)
		answer, err := c.KeepAliveOnce(ctx, lease.id)
		cancel()
		lived := time.Since(lease.asked)
		if err == rpctypes.ErrLeaseNotFound {
			if lived < unrenewedTTL {
				t.Fatalf("the lease %d has ended %s after its grant, want not earlier than %s", lease.id, lived, unrenewedTTL)
			}
			return
		}
		if err != nil {
			t.Fatalf("keep alive of the lease %d: answer %v, error %v", lease.id, answer, err)
		}
	}
	t.Fatalf("no lease has ended in %s, none of them was kept alive", time.Since(start))
}

// A lease of 2 seconds that nobody keeps alive ends: its keep alive is
// answered with a time to live of 0 not earlier than 2 seconds and not later
// than 15 seconds after the grant. The test polls and does not sleep a fixed
// time: etcd ends a lease some time after its time to live.
func TestLeaseExpires(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		awaitEnd(t, c, grantUnrenewed(t, c))
	})
}

// Only on kine: a grant that asks for a lease number of its own is refused
// with InvalidArgument, kine chooses the number. etcd grants such a lease,
// so the test is skipped there.
func TestGrantWithIDRejectedOnKine(t *testing.T) {
	if currentTarget(t) == targetEtcd {
		t.Skip("etcd grants a lease with the number the client asks for")
	}
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const id = 1<<30 + 7
		ctx := requestContext(t)
		leases := etcdserverpb.NewLeaseClient(c.ActiveConnection())

		resp, err := leases.LeaseGrant(ctx, &etcdserverpb.LeaseGrantRequest{TTL: 60, ID: id})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("grant of the lease %d: answer %v, error %v, want the code InvalidArgument", id, resp, err)
		}
	})
}

// Only on kine: a key written under a lease number below 1<<30 that nobody
// granted lives that many seconds from its write, the way every key with a
// time to live did before kine kept leases. etcd refuses such a write, so
// the test is skipped there.
func TestLegacyLeaseKeyExpiresOnKine(t *testing.T) {
	if currentTarget(t) == targetEtcd {
		t.Skip("etcd refuses a write under a lease that was not granted")
	}
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const key = "/registry/events/default/web.1"
		const seconds = 2
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()

		beforeWrite := time.Now()
		written := putUnderLease(ctx, t, c, key, 0, seconds)
		if lease := get(t, c, key).Lease; lease != seconds {
			t.Errorf("key is under the lease %d, want %d", lease, seconds)
		}

		events := watchEvents{watch: c.Watch(ctx, key, clientv3.WithRev(written+1))}
		event := events.next(t, leaseExpiryTimeout)
		if event.Type != clientv3.EventTypeDelete || string(event.Kv.Key) != key {
			t.Fatalf("event = %s of %s, want DELETE of %s", event.Type, event.Kv.Key, key)
		}
		if lived := time.Since(beforeWrite); lived < seconds*time.Second {
			t.Errorf("key lived %s, want at least %d seconds", lived, seconds)
		}
	})
}
