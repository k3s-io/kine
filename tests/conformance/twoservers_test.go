package conformance

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
	"go.uber.org/zap"
	"google.golang.org/grpc"
)

// The tests of this file are about a client that has the addresses of two
// kine servers on one PostgreSQL: its requests may go to either. They are
// skipped on the other targets.

// queueRoute sends the reads sorted or filtered by create revision, the read
// of the queue of a mutex and of the leader of an election, to another
// server than the rest of the requests of a client, while it is on.
type queueRoute struct {
	on    atomic.Bool
	other *clientv3.Client
}

func (r *queueRoute) intercept(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	read, ok := req.(*etcdserverpb.RangeRequest)
	if ok && r.on.Load() && (read.MaxCreateRevision != 0 || read.SortTarget == etcdserverpb.RangeRequest_CREATE) {
		cc = r.other.ActiveConnection()
	}
	return invoker(ctx, method, req, reply, cc, opts...)
}

// splitClient starts two kine on one empty database and returns a client
// whose requests go to the first one, but for the reads of a queue, which
// go to the second one once the route is switched on.
func splitClient(t *testing.T) (*clientv3.Client, *queueRoute) {
	t.Helper()
	if currentTarget(t) != targetKinePostgres {
		t.Skipf("needs two kine servers on one PostgreSQL: %s=%s", targetEnv, targetKinePostgres)
	}
	backend := postgresEndpoint(t)
	route := &queueRoute{}
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   startKine(t, backend),
		DialTimeout: requestTimeout,
		Logger:      zap.NewNop(),
		DialOptions: []grpc.DialOption{grpc.WithChainUnaryInterceptor(route.intercept)},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	if _, err := client.Get(requestContext(t), "/conformance/ready"); err != nil {
		t.Fatalf("kine is not ready: %v", err)
	}
	route.other = kineClient(t, backend)
	return client, route
}

// TestMutexThroughTwoServers: a session holds a mutex, taken through the
// first kine. Right then another session asks for it: its acquire goes to
// the first kine and its read of the queue to the second one, which has not
// polled the row of the holder yet. The second session must not get the
// mutex while the first holds it, and gets it after the unlock. Several
// mutexes one after another: the second kine is behind anew every time.
func TestMutexThroughTwoServers(t *testing.T) {
	client, route := splitClient(t)
	ctx := recipeContext(t)
	route.on.Store(true)
	for round := range 3 {
		prefix := fmt.Sprintf("/split/lock-%d", round)
		holder := concurrency.NewMutex(newSession(ctx, t, client, 60), prefix)
		waiter := concurrency.NewMutex(newSession(ctx, t, client, 60), prefix)
		if err := holder.Lock(ctx); err != nil {
			t.Fatalf("lock of the first session: %v", err)
		}
		locked := make(chan error, 1)
		go func() { locked <- waiter.Lock(ctx) }()
		select {
		case err := <-locked:
			t.Fatalf("mutex %d: the lock of the second session returned %v while the first holds the mutex", round, err)
		case <-time.After(settleTime):
		}
		if err := holder.Unlock(ctx); err != nil {
			t.Fatalf("unlock of the first session: %v", err)
		}
		wantLocked(ctx, t, locked)
	}
}

// TestLeaderThroughOtherServerAfterWin: a session wins an election through
// the first kine, and right after the answer the leader is asked through
// the second one: it is that session.
func TestLeaderThroughOtherServerAfterWin(t *testing.T) {
	client, route := splitClient(t)
	ctx := recipeContext(t)
	for round := range 3 {
		election := concurrency.NewElection(newSession(ctx, t, client, 60), fmt.Sprintf("/split/election-%d/", round))
		value := fmt.Sprintf("candidate-%d", round)
		route.on.Store(false)
		if err := election.Campaign(ctx, value); err != nil {
			t.Fatalf("campaign: %v", err)
		}
		route.on.Store(true)
		wantLeader(ctx, t, election, value)
	}
}

// TestSortedReadThroughServerBehindCompaction: keys are written and the log
// is compacted at the last of them through the first kine; the second one
// has settled below that. A read sorted by create revision through the
// second kine is answered with every key, not refused as one of a compacted
// revision.
func TestSortedReadThroughServerBehindCompaction(t *testing.T) {
	client, route := splitClient(t)
	route.on.Store(true)
	for round := range 3 {
		prefix := fmt.Sprintf("/split/compacted-%d/", round)
		var want []string
		var last int64
		for i := range 5 {
			key := fmt.Sprintf("%s%d", prefix, i)
			last = put(t, client, key, "v")
			want = append(want, key)
		}
		compact(t, client, last)
		checkRange(t, client, prefix, want, clientv3.WithPrefix(), clientv3.WithSort(clientv3.SortByCreateRevision, clientv3.SortAscend))
	}
}
