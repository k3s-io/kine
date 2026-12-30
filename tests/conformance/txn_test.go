package conformance

import (
	"context"
	"fmt"
	"testing"

	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The transactions of the lock and election recipes of the etcd client
// (go.etcd.io/etcd/client/v3/concurrency), sent the way the recipes send them.

// commit sends the transaction, which has to be answered.
func commit(t testing.TB, what string, txn clientv3.Txn) *clientv3.TxnResponse {
	t.Helper()
	resp, err := txn.Commit()
	if err != nil {
		t.Fatalf("%s: %v", what, err)
	}
	return resp
}

// acquire sends the transaction a mutex takes its place in the queue with:
// the key of the session is created when it is not there, and the oldest
// key of the queue is read with it.
func acquire(ctx context.Context, t testing.TB, c *clientv3.Client, prefix string, lease clientv3.LeaseID) (key string, resp *clientv3.TxnResponse) {
	t.Helper()
	key = fmt.Sprintf("%s%x", prefix, lease)
	resp = commit(t, "acquire of "+key, c.Txn(ctx).
		If(clientv3.Compare(clientv3.CreateRevision(key), "=", 0)).
		Then(clientv3.OpPut(key, "", clientv3.WithLease(lease)), clientv3.OpGet(prefix, clientv3.WithFirstCreate()...)).
		Else(clientv3.OpGet(key), clientv3.OpGet(prefix, clientv3.WithFirstCreate()...)))
	return key, resp
}

// wantRangeOf checks that the answer at the place in the transaction is a
// read that returned the one key, and returns its create revision.
func wantRangeOf(t testing.TB, resp *clientv3.TxnResponse, place int, key string) int64 {
	t.Helper()
	if len(resp.Responses) <= place {
		t.Fatalf("the transaction has %d answers, want one at the place %d", len(resp.Responses), place)
	}
	read := resp.Responses[place].GetResponseRange()
	if read == nil {
		t.Fatalf("the answer %d is %v, want a read", place, resp.Responses[place])
	}
	if len(read.Kvs) != 1 || string(read.Kvs[0].Key) != key {
		t.Fatalf("the read at the place %d returned %v, want the one key %s", place, read.Kvs, key)
	}
	return read.Kvs[0].CreateRevision
}

// The transaction of a mutex as the recipe sends it, for two sessions.
// Taking a place answers with success, a header revision equal to the create
// revision of the own key, a put answer and a read with the oldest key of
// the queue: the own key for the first session, the key of the first
// session for the second. The same transaction sent again by the second
// session fails its comparison and has two reads: the own key, with the
// create revision of the first answer, and the oldest key.
func TestTxnAcquireShape(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const prefix = "/txn/lock/"
		ctx := requestContext(t)
		first, second := grantFor(ctx, t, c, 60), grantFor(ctx, t, c, 60)

		firstKey, resp := acquire(ctx, t, c, prefix, first)
		if !resp.Succeeded || len(resp.Responses) != 2 || resp.Responses[0].GetResponsePut() == nil {
			t.Fatalf("the first acquire: succeeded %v, answers %v; want success, a put and a read", resp.Succeeded, resp.Responses)
		}
		if created := wantRangeOf(t, resp, 1, firstKey); created != resp.Header.Revision {
			t.Errorf("the first acquire: header revision %d, create revision of the key %d; want them equal", resp.Header.Revision, created)
		}
		if stored := get(t, c, firstKey); stored.CreateRevision != resp.Header.Revision || stored.Lease != int64(first) {
			t.Errorf("the key of the first session is stored with create revision %d under lease %x, want %d and %x", stored.CreateRevision, stored.Lease, resp.Header.Revision, first)
		}

		secondKey, resp := acquire(ctx, t, c, prefix, second)
		if !resp.Succeeded || len(resp.Responses) != 2 || resp.Responses[0].GetResponsePut() == nil {
			t.Fatalf("the second acquire: succeeded %v, answers %v; want success, a put and a read", resp.Succeeded, resp.Responses)
		}
		secondCreated := resp.Header.Revision
		if stored := get(t, c, secondKey); stored.CreateRevision != secondCreated {
			t.Errorf("the second acquire: header revision %d, create revision of the key %d; want them equal", secondCreated, stored.CreateRevision)
		}
		if oldest := wantRangeOf(t, resp, 1, firstKey); oldest >= secondCreated {
			t.Errorf("the oldest key was created at %d, want before the key of the second session at %d", oldest, secondCreated)
		}

		_, resp = acquire(ctx, t, c, prefix, second)
		if resp.Succeeded || len(resp.Responses) != 2 {
			t.Fatalf("the repeated acquire: succeeded %v, %d answers; want a failed comparison and two reads", resp.Succeeded, len(resp.Responses))
		}
		if own := wantRangeOf(t, resp, 0, secondKey); own != secondCreated {
			t.Errorf("the repeated acquire read the own key with create revision %d, want %d", own, secondCreated)
		}
		wantRangeOf(t, resp, 1, firstKey)
	})
}

// The three transactions of an election as the recipe sends them, on one
// key. A campaign creates the key under the lease and answers with its
// create revision in the header; sent again it fails and reads the key. A
// proclaim rewrites the value where the create revision is the one of the
// campaign: the key keeps its create revision and its lease. A resign
// deletes the key on the same condition. A proclaim and a resign with
// another create revision fail and change nothing.
func TestTxnCampaignProclaimResign(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		ctx := requestContext(t)
		lease := grantFor(ctx, t, c, 60)
		key := fmt.Sprintf("/txn/election/%x", lease)
		campaign := func() *clientv3.TxnResponse {
			return commit(t, "campaign", c.Txn(ctx).
				If(clientv3.Compare(clientv3.CreateRevision(key), "=", 0)).
				Then(clientv3.OpPut(key, "one", clientv3.WithLease(lease))).
				Else(clientv3.OpGet(key)))
		}
		proclaim := func(created int64) *clientv3.TxnResponse {
			return commit(t, "proclaim", c.Txn(ctx).
				If(clientv3.Compare(clientv3.CreateRevision(key), "=", created)).
				Then(clientv3.OpPut(key, "two", clientv3.WithLease(lease))))
		}
		resign := func(created int64) *clientv3.TxnResponse {
			return commit(t, "resign", c.Txn(ctx).
				If(clientv3.Compare(clientv3.CreateRevision(key), "=", created)).
				Then(clientv3.OpDelete(key)))
		}

		resp := campaign()
		created := resp.Header.Revision
		if !resp.Succeeded || len(resp.Responses) != 1 || resp.Responses[0].GetResponsePut() == nil {
			t.Fatalf("campaign: succeeded %v, answers %v; want success and a put", resp.Succeeded, resp.Responses)
		}
		if stored := get(t, c, key); stored.CreateRevision != created || string(stored.Value) != "one" {
			t.Fatalf("after the campaign the key has create revision %d and value %q, want %d and one", stored.CreateRevision, stored.Value, created)
		}
		if resp = campaign(); resp.Succeeded {
			t.Fatal("the campaign sent again succeeded, want a failed comparison")
		}
		if again := wantRangeOf(t, resp, 0, key); again != created {
			t.Errorf("the campaign sent again read the create revision %d, want %d", again, created)
		}

		for _, other := range []int64{created - 1, created + 1} {
			if resp = proclaim(other); resp.Succeeded || len(resp.Responses) != 0 {
				t.Fatalf("proclaim with the create revision %d instead of %d: succeeded %v, answers %v; want a failed comparison without answers", other, created, resp.Succeeded, resp.Responses)
			}
			if resp = resign(other); resp.Succeeded || len(resp.Responses) != 0 {
				t.Fatalf("resign with the create revision %d instead of %d: succeeded %v, answers %v; want a failed comparison without answers", other, created, resp.Succeeded, resp.Responses)
			}
		}
		if stored := get(t, c, key); stored.ModRevision != created || string(stored.Value) != "one" {
			t.Fatalf("after the failed transactions the key has mod revision %d and value %q, want %d and one", stored.ModRevision, stored.Value, created)
		}

		resp = proclaim(created)
		if !resp.Succeeded || len(resp.Responses) != 1 || resp.Responses[0].GetResponsePut() == nil {
			t.Fatalf("proclaim: succeeded %v, answers %v; want success and a put", resp.Succeeded, resp.Responses)
		}
		stored := get(t, c, key)
		if stored.CreateRevision != created || stored.ModRevision != resp.Header.Revision || stored.ModRevision <= created {
			t.Errorf("after the proclaim the key has create revision %d and mod revision %d; want %d and the header revision %d, above it", stored.CreateRevision, stored.ModRevision, created, resp.Header.Revision)
		}
		if string(stored.Value) != "two" || stored.Lease != int64(lease) {
			t.Errorf("after the proclaim the key has value %q under lease %x, want two under %x", stored.Value, stored.Lease, lease)
		}

		resp = resign(created)
		if !resp.Succeeded || len(resp.Responses) != 1 || resp.Responses[0].GetResponseDeleteRange().GetDeleted() != 1 {
			t.Fatalf("resign: succeeded %v, answers %v; want success and one key deleted", resp.Succeeded, resp.Responses)
		}
		if resp.Header.Revision <= stored.ModRevision {
			t.Errorf("resign: header revision %d, want above the revision of the proclaim %d", resp.Header.Revision, stored.ModRevision)
		}
		wantNoKeys(ctx, t, c, key)
	})
}

// Only on kine: a transaction that is none of the kinds kine knows is
// refused as before, with InvalidArgument, and writes nothing: two
// comparisons, a write of a key other than the compared one, a write where
// the comparison fails. etcd runs all three, so the test is skipped there.
func TestTxnUnsupportedStillRejected(t *testing.T) {
	if currentTarget(t) == targetEtcd {
		t.Skip("etcd runs a transaction of any shape")
	}
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const key, other = "/txn/refused/key", "/txn/refused/other"
		ctx := requestContext(t)
		absent := clientv3.Compare(clientv3.CreateRevision(key), "=", 0)
		refused := map[string]clientv3.Txn{
			"two comparisons": c.Txn(ctx).
				If(absent, clientv3.Compare(clientv3.CreateRevision(other), "=", 0)).
				Then(clientv3.OpPut(key, "v"), clientv3.OpGet(key)),
			"a write of another key": c.Txn(ctx).
				If(absent).
				Then(clientv3.OpPut(other, "v"), clientv3.OpGet(key)),
			"a write where the comparison fails": c.Txn(ctx).
				If(clientv3.Compare(clientv3.CreateRevision(key), "=", 5)).
				Then(clientv3.OpGet(key)).
				Else(clientv3.OpPut(key, "v")),
		}
		for name, txn := range refused {
			if resp, err := txn.Commit(); status.Code(err) != codes.InvalidArgument {
				t.Errorf("%s: answer %v, error %v; want the code InvalidArgument", name, resp, err)
			}
		}
		wantNoKeys(ctx, t, c, "/txn/refused/")
	})
}
