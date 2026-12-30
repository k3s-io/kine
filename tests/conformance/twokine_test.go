package conformance

import (
	"context"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// Two kine servers on one PostgreSQL database; the tests need the
// kine-postgres target.

// twoKine starts two kine on one empty database and returns a client of
// each, and what stops the first kine. On another target the test is
// skipped.
func twoKine(t *testing.T) (first, second *clientv3.Client, stopFirst func()) {
	t.Helper()
	target := currentTarget(t)
	if target != targetKinePostgres {
		t.Skipf("two kine on one database need the target %s", targetKinePostgres)
	}
	database := postgresEndpoint(t)
	firstEndpoints, stopFirst := runKine(t, database)
	first = connect(t, target, firstEndpoints)
	second = connect(t, target, startKine(t, database))
	return first, second, stopFirst
}

// noEvents fails the test when the watch has brought anything.
func noEvents(t *testing.T, watch clientv3.WatchChan, whose string) {
	t.Helper()
	select {
	case resp := <-watch:
		t.Errorf("the watch of the %s kine has got %d events, error %v; want none: %v", whose, len(resp.Events), resp.Err(), resp.Events)
	default:
	}
}

// A lease granted through the first kine and kept alive through the second
// one is still there after more than its time to live, and so is the key
// written under it: both kine have it as it was written, and their watchers
// have seen nothing. The time to live is 1 second: the first kine reads the
// renewals from the database once a second, so its timer fires at renewals
// it has not seen yet.
func TestLeaseGrantedOnOneRenewedOnOther(t *testing.T) {
	const (
		key        = "/locks/renewed-elsewhere"
		ttl        = 1
		renewEvery = 250 * time.Millisecond
		renewFor   = 6 * time.Second
	)
	first, second, _ := twoKine(t)

	ctx, cancel := context.WithTimeout(t.Context(), requestTimeout)
	lease, err := first.Grant(ctx, ttl)
	cancel()
	if err != nil {
		t.Fatalf("lease grant through the first kine: %v", err)
	}
	start := time.Now()
	written := putPlain(requestContext(t), t, first, key, lease.ID)
	seenByFirst := first.Watch(t.Context(), key, clientv3.WithRev(written+1))
	seenBySecond := second.Watch(t.Context(), key, clientv3.WithRev(written+1))

	for renewal := 1; time.Since(start) < renewFor; renewal++ {
		time.Sleep(time.Until(start.Add(time.Duration(renewal) * renewEvery)))
		ctx, cancel := context.WithTimeout(t.Context(), requestTimeout)
		answer, err := second.KeepAliveOnce(ctx, lease.ID)
		cancel()
		if err != nil || answer.TTL != ttl {
			t.Fatalf("keep alive through the second kine %s after the grant: answer %v, error %v, want the time to live %d", time.Since(start), answer, err, ttl)
		}
	}

	ctx, cancel = context.WithTimeout(t.Context(), requestTimeout)
	defer cancel()
	if answer, err := first.KeepAliveOnce(ctx, lease.ID); err != nil || answer.TTL != ttl {
		t.Errorf("keep alive through the first kine after %s of renewals through the second: answer %v, error %v, want the time to live %d", renewFor, answer, err, ttl)
	}
	wantStoredAt(ctx, t, first, key, written)
	wantStoredAt(ctx, t, second, key, written)
	noEvents(t, seenByFirst, "first")
	noEvents(t, seenBySecond, "second")
}

// The first kine granted a lease, a key was written under it, and the first
// kine was stopped: the second kine ends the lease and deletes the key, not
// earlier than the time to live after the grant. The key is read after the
// stop: it is still there, so it was not the first kine that ended the
// lease while it was stopping.
func TestLeaseExpiresWhenGranterGone(t *testing.T) {
	const key = "/locks/granter-gone"
	const ttl = 5 // seconds: longer than the first kine takes to stop
	first, second, stopFirst := twoKine(t)

	asked := time.Now()
	lease := grantFor(requestContext(t), t, first, ttl)
	written := putPlain(requestContext(t), t, first, key, lease)
	events := watchEvents{watch: second.Watch(t.Context(), key, clientv3.WithRev(written+1))}
	stopFirst()
	stopped := time.Since(asked)
	if stopped >= ttl*time.Second {
		t.Fatalf("the first kine was gone %s after the grant: the lease of %d seconds may have ended in it", stopped, ttl)
	}
	wantStoredAt(requestContext(t), t, second, key, written)

	wantDeletes(t, &events, leaseExpiryTimeout, key)
	if lived := time.Since(asked); lived < ttl*time.Second {
		t.Errorf("the key was deleted %s after the grant of its lease, want not earlier than %d seconds", lived, ttl)
	}
	wantNoKeys(requestContext(t), t, second, key)
	if _, err := second.KeepAliveOnce(requestContext(t), lease); err != rpctypes.ErrLeaseNotFound {
		t.Errorf("keep alive of the lease after its key was deleted: error %v, want %v", err, rpctypes.ErrLeaseNotFound)
	}
}

// A key is written under a lease through the first kine, which keeps the
// lease alive, and the second kine is started anew twice: when the key is
// just written, and when its lease was renewed since. The second kine finds
// the key in its list at the start and leaves it: 9 seconds later, three
// times the time to live, the key is as it was written and nobody has seen
// an event of it. Then the lease is revoked through the second kine, and
// the key goes.
func TestRestartedKineKeepsKeyOfRenewedLease(t *testing.T) {
	const key = "/locks/held-over-restart"
	const ttl = 3
	const observeFor = 3 * ttl * time.Second
	t.Parallel()
	target := currentTarget(t)
	if target != targetKinePostgres {
		t.Skipf("two kine on one database need the target %s", targetKinePostgres)
	}
	database := postgresEndpoint(t)
	first := connect(t, target, startKine(t, database))

	lease := grantFor(requestContext(t), t, first, ttl)
	alive, err := first.KeepAlive(t.Context(), lease)
	if err != nil {
		t.Fatalf("keep alive through the first kine: %v", err)
	}
	written := putPlain(requestContext(t), t, first, key, lease)
	seenByFirst := first.Watch(t.Context(), key, clientv3.WithRev(written+1))

	var second *clientv3.Client
	for start := range 2 {
		endpoints, stopSecond := runKine(t, database)
		second = connect(t, target, endpoints)
		seenBySecond := second.Watch(t.Context(), key, clientv3.WithRev(written+1))
		for observed := time.After(observeFor); ; {
			select {
			case _, open := <-alive:
				if !open {
					t.Fatalf("start %d of the second kine: the keep alive through the first kine has ended, the lease is gone", start+1)
				}
				continue
			case <-observed:
			}
			break
		}
		wantStoredAt(requestContext(t), t, first, key, written)
		wantStoredAt(requestContext(t), t, second, key, written)
		noEvents(t, seenByFirst, "first")
		noEvents(t, seenBySecond, "second")
		if start == 0 {
			second.Close()
			stopSecond()
		}
	}

	events := watchEvents{watch: seenByFirst}
	if _, err := second.Revoke(requestContext(t), lease); err != nil {
		t.Fatalf("revoke through the second kine: %v", err)
	}
	wantDeletes(t, &events, requestTimeout, key)
}
