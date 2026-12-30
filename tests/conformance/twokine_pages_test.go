package conformance

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// What a kine reads at its start from a PostgreSQL that holds more leases,
// and more keys under leases, than one page of its lists: 1000.

const (
	// morePagesThanOne is more than the page and not a multiple of it.
	morePagesThanOne = 1100
	// writers is how many requests of a test are under way at once.
	writers = 16
)

// inParallel calls the function for every number below count, a few at a
// time, and fails the test with the first error.
func inParallel(t *testing.T, count int, what string, call func(ctx context.Context, i int) error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	numbers := make(chan int)
	failures := make(chan error, writers)
	var workers sync.WaitGroup
	for range writers {
		workers.Go(func() {
			for i := range numbers {
				if err := call(ctx, i); err != nil {
					failures <- fmt.Errorf("%s %d: %w", what, i, err)
					cancel()
					return
				}
			}
		})
	}
feed:
	for i := range count {
		select {
		case numbers <- i:
		case <-ctx.Done():
			break feed
		}
	}
	close(numbers)
	workers.Wait()
	select {
	case err := <-failures:
		t.Fatal(err)
	default:
	}
}

// The first kine has granted 1100 leases and is gone. A kine started after
// that reads them page by page and ends every one of them: a lease its list
// had skipped would be kept for ever, nobody else knows of it.
func TestLeaseListLongerThanPage(t *testing.T) {
	const ttl = 20 // seconds: longer than the grants and the stop take
	// the time to live, the ticks of the lessor, and the time to delete the records one by one on a busy
	// machine
	const endedIn = (ttl+3)*time.Second + 2*time.Minute
	t.Parallel()
	target := currentTarget(t)
	if target != targetKinePostgres {
		t.Skipf("two kine on one database need the target %s", targetKinePostgres)
	}
	database := postgresEndpoint(t)
	endpoints, stopFirst := runKine(t, database)
	first := connect(t, target, endpoints)

	asked := time.Now()
	leases := make([]clientv3.LeaseID, morePagesThanOne)
	inParallel(t, len(leases), "grant", func(ctx context.Context, i int) error {
		lease, err := first.Grant(ctx, ttl)
		if err == nil {
			leases[i] = lease.ID
		}
		return err
	})
	first.Close()
	stopFirst()
	if gone := time.Since(asked); gone >= ttl*time.Second {
		t.Fatalf("the first kine was gone %s after the first grant: leases of %d seconds may have ended in it", gone, ttl)
	}

	second := connect(t, target, startKine(t, database))
	// a keep alive would renew a lease that is still there: the test waits
	// until the records are gone, and asks about every lease only then
	started := time.Now()
	for time.Since(started) < endedIn {
		records, err := second.Get(requestContext(t), "/kine/leases/", clientv3.WithPrefix(), clientv3.WithCountOnly())
		if err != nil {
			t.Fatalf("counting the records of the leases: %v", err)
		}
		if records.Count == 0 && time.Since(started) > ttl*time.Second {
			break
		}
		time.Sleep(time.Second)
	}
	var mu sync.Mutex
	var alive []clientv3.LeaseID
	inParallel(t, len(leases), "keep alive", func(ctx context.Context, i int) error {
		answer, err := second.KeepAliveOnce(ctx, leases[i])
		if err == rpctypes.ErrLeaseNotFound {
			return nil
		}
		if err == nil {
			mu.Lock()
			defer mu.Unlock()
			alive = append(alive, answer.ID)
		}
		return err
	})
	if len(alive) != 0 {
		t.Errorf("%d of %d leases are still there %s after the start of the second kine, the first is %d; want none", len(alive), len(leases), time.Since(started).Round(time.Second), alive[0])
	}
}

// 1100 keys are written under one lease, and the kine they were written
// through is gone. A kine started after that reads them page by page, and
// a revoke of the lease through it deletes every one of them: a key its
// list had skipped would be left, nobody else knows of it. The keys under
// no lease stay.
func TestLeasedKeyListLongerThanPage(t *testing.T) {
	const prefix = "/locks/many/"
	t.Parallel()
	target := currentTarget(t)
	if target != targetKinePostgres {
		t.Skipf("two kine on one database need the target %s", targetKinePostgres)
	}
	database := postgresEndpoint(t)
	endpoints, stopFirst := runKine(t, database)
	first := connect(t, target, endpoints)

	// keys under no lease on both sides of the keys of the lease
	put(t, first, "/a", "value")
	put(t, first, "/z", "value")
	lease := grantFor(requestContext(t), t, first, heldLease)
	inParallel(t, morePagesThanOne, "put", func(ctx context.Context, i int) error {
		_, err := first.Put(ctx, fmt.Sprintf("%s%04d", prefix, i), "value", clientv3.WithLease(lease))
		return err
	})
	first.Close()
	stopFirst()

	second := connect(t, target, startKine(t, database))
	stored, err := second.Get(requestContext(t), prefix, clientv3.WithPrefix(), clientv3.WithCountOnly())
	if err != nil || stored.Count != morePagesThanOne {
		t.Fatalf("keys under the lease before its revoke: %v, error %v, want %d", stored, err, morePagesThanOne)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	if _, err := second.Revoke(ctx, lease); err != nil {
		t.Fatalf("revoke through the second kine: %v", err)
	}
	// the kine may not have read the keys yet when the revoke comes: it
	// deletes them once it has, after the answer of the revoke
	var left *clientv3.GetResponse
	// one by one, which takes its time on a busy machine
	const deletedIn = 3 * time.Minute
	for revoked := time.Now(); time.Since(revoked) < deletedIn; time.Sleep(500 * time.Millisecond) {
		if left, err = second.Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithKeysOnly()); err != nil {
			t.Fatalf("get %s: %v", prefix, err)
		}
		if len(left.Kvs) == 0 {
			break
		}
	}
	if len(left.Kvs) != 0 {
		t.Errorf("%d keys are left under %s %s after the revoke, the first is %s; want none", len(left.Kvs), prefix, deletedIn, left.Kvs[0].Key)
	}
	get(t, second, "/a")
	get(t, second, "/z")
}
