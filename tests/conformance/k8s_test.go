package conformance

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/kubernetes"
)

// create stores a new key the way kube-apiserver does and returns its
// revision.
func create(t testing.TB, c *clientv3.Client, key, value string) int64 {
	t.Helper()
	resp, err := apiserver(c).OptimisticPut(requestContext(t), key, []byte(value), 0, kubernetes.PutOptions{})
	if err != nil {
		t.Fatalf("create %s: %v", key, err)
	}
	if !resp.Succeeded {
		t.Fatalf("create %s did not succeed", key)
	}
	return resp.Revision
}

// leaseTTL is the time to live of the leases here, in seconds.
const leaseTTL = 5

// leaseExpiryTimeout bounds the wait for the delete of a key whose lease
// ended: etcd expires a lease some time after its time to live.
const leaseExpiryTimeout = 30 * time.Second

// putUnderNewLease grants a lease and writes the key under it the way
// kube-apiserver writes a key with a time to live; it returns the revision.
func putUnderNewLease(ctx context.Context, t testing.TB, c *clientv3.Client, key string, expectedRevision int64) int64 {
	t.Helper()
	return putUnderLease(ctx, t, c, key, expectedRevision, grant(ctx, t, c))
}

// grant returns a new lease of leaseTTL seconds.
func grant(ctx context.Context, t testing.TB, c *clientv3.Client) clientv3.LeaseID {
	t.Helper()
	lease, err := c.Grant(ctx, leaseTTL)
	if err != nil {
		t.Fatalf("lease grant: %v", err)
	}
	return lease.ID
}

// putUnderLease writes the key under the lease and returns the revision.
func putUnderLease(ctx context.Context, t testing.TB, c *clientv3.Client, key string, expectedRevision int64, lease clientv3.LeaseID) int64 {
	t.Helper()
	resp, err := apiserver(c).OptimisticPut(ctx, key, []byte("value"), expectedRevision, kubernetes.PutOptions{LeaseID: lease})
	if err != nil {
		t.Fatalf("put %s under lease %x: %v", key, lease, err)
	}
	if !resp.Succeeded {
		t.Fatalf("put %s under lease %x at revision %d did not succeed", key, lease, expectedRevision)
	}
	return resp.Revision
}

// describe puts everything a watcher of kube-apiserver reads from an event
// into one line.
func describe(event *clientv3.Event) string {
	previous := "<none>"
	if event.PrevKv != nil {
		previous = string(event.PrevKv.Value)
	}
	return fmt.Sprintf("%s %s=%q previous=%q revision=%d", event.Type, event.Kv.Key, event.Kv.Value, previous, event.Kv.ModRevision)
}

// wantStored checks the key a refused transaction returned.
func wantStored(t testing.TB, got *mvccpb.KeyValue, value string, modRevision int64) {
	t.Helper()
	if got == nil {
		t.Fatalf("refused transaction returned no key, want value %q at revision %d", value, modRevision)
	}
	if string(got.Value) != value || got.ModRevision != modRevision {
		t.Errorf("refused transaction returned value %q at revision %d, want %q at %d", got.Value, got.ModRevision, value, modRevision)
	}
}

// The requests here are the ones kube-apiserver sends, built by the same
// client package it uses.

// Create transaction (mod revision is 0, then put, else get): the first one
// succeeds, the second one does not and returns the stored value.
func TestK8sCreate(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const key = "/registry/pods/default/web"
		store := apiserver(c)
		ctx := requestContext(t)

		first, err := store.OptimisticPut(ctx, key, []byte("one"), 0, kubernetes.PutOptions{GetOnFailure: true})
		if err != nil {
			t.Fatalf("first create: %v", err)
		}
		if !first.Succeeded || first.Revision <= 0 {
			t.Fatalf("first create: succeeded %v at revision %d, want success at a revision", first.Succeeded, first.Revision)
		}
		if kv := get(t, c, key); string(kv.Value) != "one" || kv.ModRevision != first.Revision {
			t.Errorf("created key has value %q at revision %d, want %q at %d", kv.Value, kv.ModRevision, "one", first.Revision)
		}

		second, err := store.OptimisticPut(ctx, key, []byte("two"), 0, kubernetes.PutOptions{GetOnFailure: true})
		if err != nil {
			t.Fatalf("second create: %v", err)
		}
		if second.Succeeded {
			t.Fatal("second create of the same key succeeded")
		}
		wantStored(t, second.KV, "one", first.Revision)
	})
}

// Update by revision: with the current revision it succeeds, with a stale
// one it does not and returns the current value and revision.
func TestK8sUpdate(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const key = "/registry/pods/default/web"
		store := apiserver(c)
		ctx := requestContext(t)
		created := create(t, c, key, "one")

		fresh, err := store.OptimisticPut(ctx, key, []byte("two"), created, kubernetes.PutOptions{GetOnFailure: true})
		if err != nil {
			t.Fatalf("update at the current revision: %v", err)
		}
		if !fresh.Succeeded || fresh.Revision <= created {
			t.Fatalf("update at the current revision %d: succeeded %v at revision %d, want success at a greater one", created, fresh.Succeeded, fresh.Revision)
		}
		if kv := get(t, c, key); string(kv.Value) != "two" || kv.ModRevision != fresh.Revision || kv.CreateRevision != created {
			t.Errorf("updated key has value %q, revision %d, create revision %d, want %q, %d, %d", kv.Value, kv.ModRevision, kv.CreateRevision, "two", fresh.Revision, created)
		}

		stale, err := store.OptimisticPut(ctx, key, []byte("three"), created, kubernetes.PutOptions{GetOnFailure: true})
		if err != nil {
			t.Fatalf("update at a stale revision: %v", err)
		}
		if stale.Succeeded {
			t.Fatalf("update at the stale revision %d succeeded", created)
		}
		wantStored(t, stale.KV, "two", fresh.Revision)
	})
}

// Delete by revision: with a stale revision it does not delete and returns
// the current value, with the current one it deletes the key.
func TestK8sDelete(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const key = "/registry/pods/default/web"
		store := apiserver(c)
		ctx := requestContext(t)
		created := create(t, c, key, "one")
		updated, err := store.OptimisticPut(ctx, key, []byte("two"), created, kubernetes.PutOptions{})
		if err != nil || !updated.Succeeded {
			t.Fatalf("update: succeeded %v, error %v", updated.Succeeded, err)
		}

		stale, err := store.OptimisticDelete(ctx, key, created, kubernetes.DeleteOptions{GetOnFailure: true})
		if err != nil {
			t.Fatalf("delete at a stale revision: %v", err)
		}
		if stale.Succeeded {
			t.Fatalf("delete at the stale revision %d succeeded", created)
		}
		wantStored(t, stale.KV, "two", updated.Revision)

		fresh, err := store.OptimisticDelete(ctx, key, updated.Revision, kubernetes.DeleteOptions{GetOnFailure: true})
		if err != nil {
			t.Fatalf("delete at the current revision: %v", err)
		}
		if !fresh.Succeeded || fresh.Revision <= updated.Revision {
			t.Fatalf("delete at the current revision %d: succeeded %v at revision %d, want success at a greater one", updated.Revision, fresh.Succeeded, fresh.Revision)
		}
		after, err := store.Get(ctx, key, kubernetes.GetOptions{})
		if err != nil {
			t.Fatalf("get after delete: %v", err)
		}
		if after.KV != nil {
			t.Errorf("key still has value %q after its delete", after.KV.Value)
		}
	})
}

// Five keys of a prefix are listed in pages of 2 at the revision of the
// first page, with a sixth key written in between: every page reports More
// and the Count of keys left, the five keys come once each and in order, the
// sixth does not come.
func TestK8sListPaged(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const prefix = "/registry/pods/default/"
		ctx := requestContext(t)
		want := []string{prefix + "a", prefix + "b", prefix + "c", prefix + "d", prefix + "e"}
		for _, key := range want {
			create(t, c, key, "pod")
		}
		create(t, c, "/registry/secrets/default/a", "outside the prefix")

		// the request of kube-apiserver, sent directly to see More
		page := func(start string, revision int64) *clientv3.GetResponse {
			resp, err := c.Get(ctx, start, clientv3.WithRange(clientv3.GetPrefixRangeEnd(prefix)), clientv3.WithLimit(2), clientv3.WithRev(revision))
			if err != nil {
				t.Fatalf("list from %q at revision %d: %v", start, revision, err)
			}
			return resp
		}

		resp := page(prefix, 0)
		revision := resp.Header.Revision
		create(t, c, prefix+"f", "written after the first page")

		var got []string
		for i, wantCount := range []int64{5, 3, 1} {
			wantMore := wantCount > 2
			if resp.More != wantMore || resp.Count != wantCount {
				t.Errorf("page %d: more %v, count %d, want %v, %d", i+1, resp.More, resp.Count, wantMore, wantCount)
			}
			if len(resp.Kvs) == 0 {
				t.Fatalf("page %d is empty", i+1)
			}
			for _, kv := range resp.Kvs {
				got = append(got, string(kv.Key))
			}
			if wantMore {
				resp = page(got[len(got)-1]+"\x00", revision)
			}
		}
		if !slices.Equal(got, want) {
			t.Errorf("pages gave %q, want %q", got, want)
		}
	})
}

// A key of a prefix is created, updated and deleted after a list, then the
// prefix is watched from the list revision: the three events come in that
// order, each with the previous value; a key outside the prefix is not seen,
// and nothing else comes before the marker key written last.
func TestK8sWatchPrefix(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const prefix = "/registry/pods/default/"
		const key = prefix + "web"
		store := apiserver(c)
		ctx := requestContext(t)
		create(t, c, prefix+"old", "written before the list")
		list, err := store.List(ctx, prefix, kubernetes.ListOptions{})
		if err != nil {
			t.Fatalf("list: %v", err)
		}

		created := create(t, c, key, "one")
		updated, err := store.OptimisticPut(ctx, key, []byte("two"), created, kubernetes.PutOptions{})
		if err != nil || !updated.Succeeded {
			t.Fatalf("update: succeeded %v, error %v", updated.Succeeded, err)
		}
		create(t, c, "/registry/secrets/default/web", "outside the prefix")
		deleted := remove(t, c, key)
		marker := create(t, c, prefix+"marker", "last")

		events := watchEvents{watch: c.Watch(ctx, prefix, clientv3.WithPrefix(), clientv3.WithRev(list.Revision+1), clientv3.WithPrevKV(), clientv3.WithProgressNotify())}
		want := []string{
			fmt.Sprintf("PUT %s=%q previous=%q revision=%d", key, "one", "<none>", created),
			fmt.Sprintf("PUT %s=%q previous=%q revision=%d", key, "two", "one", updated.Revision),
			fmt.Sprintf("DELETE %s=%q previous=%q revision=%d", key, "", "two", deleted),
			fmt.Sprintf("PUT %s=%q previous=%q revision=%d", prefix+"marker", "last", "<none>", marker),
		}
		var got []string
		for range want {
			got = append(got, describe(events.next(t, requestTimeout)))
		}
		if !slices.Equal(got, want) {
			t.Errorf("events:\n got %q\nwant %q", got, want)
		}
	})
}

// A progress request on a watch stream is answered with a progress
// notification whose revision is not less than that of the last write.
func TestK8sWatchProgress(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const prefix = "/registry/pods/default/"
		const answerTimeout = 3 * time.Second
		ctx := requestContext(t)
		start := create(t, c, prefix+"web", "pod")
		watch := c.Watch(ctx, prefix, clientv3.WithPrefix(), clientv3.WithRev(start+1), clientv3.WithProgressNotify())
		last := create(t, c, "/registry/secrets/default/web", "outside the prefix")

		// etcd drops a request that comes before the watch is in step, so ask
		// again until answered; the regular notifications are much rarer
		deadline := time.After(answerTimeout)
		for {
			if err := c.RequestProgress(ctx); err != nil {
				t.Fatalf("progress request: %v", err)
			}
			select {
			case resp := <-watch:
				if !resp.IsProgressNotify() {
					t.Fatalf("watch answered with %d events and error %v, want a progress notification", len(resp.Events), resp.Err())
				}
				if resp.Header.Revision < last {
					t.Fatalf("progress notification at revision %d, want at least %d, the last write", resp.Header.Revision, last)
				}
				return
			case <-time.After(100 * time.Millisecond):
			case <-deadline:
				t.Fatalf("no progress notification in %s", answerTimeout)
			}
		}
	})
}

// The history is compacted the way kube-apiserver does it, then a list at a
// compacted revision fails with the compaction error, and a list at the
// revision the history was compacted to still works.
func TestK8sCompact(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const prefix = "/registry/pods/default/"
		store := apiserver(c)
		ctx := requestContext(t)
		create(t, c, prefix+"a", "pod")
		old, err := store.List(ctx, prefix, kubernetes.ListOptions{})
		if err != nil {
			t.Fatalf("list: %v", err)
		}
		create(t, c, prefix+"b", "pod")
		kept := create(t, c, prefix+"c", "pod")
		create(t, c, prefix+"d", "pod")

		compact(t, c, kept)

		if _, err := store.List(ctx, prefix, kubernetes.ListOptions{Revision: old.Revision}); !errors.Is(err, rpctypes.ErrCompacted) {
			t.Errorf("list at the compacted revision %d: error %v, want %v", old.Revision, err, rpctypes.ErrCompacted)
		}
		atKept, err := store.List(ctx, prefix, kubernetes.ListOptions{Revision: kept})
		if err != nil {
			t.Fatalf("list at the revision %d the history was compacted to: %v", kept, err)
		}
		if len(atKept.Kvs) != 3 {
			t.Errorf("list at the revision %d the history was compacted to has %d keys, want 3", kept, len(atKept.Kvs))
		}
		current, err := store.List(ctx, prefix, kubernetes.ListOptions{})
		if err != nil {
			t.Fatalf("list after the compaction: %v", err)
		}
		if len(current.Kvs) != 4 {
			t.Errorf("list after the compaction has %d keys, want 4", len(current.Kvs))
		}
	})
}

// A key under a 5 second lease that nobody renews disappears, not earlier
// than the lease allows, and its watcher sees the delete with the value the
// key had.
func TestK8sEventExpires(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const key = "/registry/events/default/web.1"
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()

		beforeGrant := time.Now()
		written := putUnderNewLease(ctx, t, c, key, 0)

		events := watchEvents{watch: c.Watch(ctx, key, clientv3.WithRev(written+1), clientv3.WithPrevKV())}
		event := events.next(t, leaseExpiryTimeout)
		lived := time.Since(beforeGrant)
		if event.Type != clientv3.EventTypeDelete || string(event.Kv.Key) != key {
			t.Fatalf("event = %s of %s, want DELETE of %s", event.Type, event.Kv.Key, key)
		}
		if previous := event.PrevKv; previous == nil || string(previous.Value) != "value" || previous.ModRevision != written {
			t.Errorf("delete event has the previous key %v, want value %q at revision %d", previous, "value", written)
		}
		if lived < leaseTTL*time.Second {
			t.Errorf("key lived %s, want at least the %d seconds of its lease", lived, leaseTTL)
		}
		after, err := apiserver(c).Get(ctx, key, kubernetes.GetOptions{})
		if err != nil {
			t.Fatalf("get after the expiry: %v", err)
		}
		if after.KV != nil {
			t.Error("key is still stored after its delete event")
		}
	})
}

// Two keys are written a second apart under one 5 second lease, the way
// kube-apiserver shares a lease between keys of about the same time to live:
// both disappear together when the lease ends, not earlier than it allows.
func TestK8sLeaseSharedByKeys(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const prefix = "/registry/events/default/"
		const first, second = prefix + "web.1", prefix + "web.2"
		const writeGap = time.Second
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()

		beforeGrant := time.Now()
		lease := grant(ctx, t, c)
		putUnderLease(ctx, t, c, first, 0, lease)
		select {
		case <-time.After(writeGap):
		case <-ctx.Done():
			t.Fatalf("waiting to write the second key: %v", ctx.Err())
		}
		written := putUnderLease(ctx, t, c, second, 0, lease)

		events := watchEvents{watch: c.Watch(ctx, prefix, clientv3.WithPrefix(), clientv3.WithRev(written+1))}
		deleted := map[string]int64{}
		for len(deleted) < 2 {
			event := events.next(t, leaseExpiryTimeout)
			if event.Type != clientv3.EventTypeDelete {
				t.Fatalf("event = %s of %s, want the DELETE of %s and of %s", event.Type, event.Kv.Key, first, second)
			}
			if len(deleted) == 0 {
				if lived := time.Since(beforeGrant); lived < leaseTTL*time.Second {
					t.Errorf("lease lived %s, want at least its %d seconds", lived, leaseTTL)
				}
			}
			deleted[string(event.Kv.Key)] = event.Kv.ModRevision
		}
		if deleted[first] != deleted[second] {
			t.Errorf("keys of one lease were deleted at revisions %d and %d, want one revision, the end of the lease", deleted[first], deleted[second])
		}
	})
}

// A key is rewritten under a new 5 second lease every 2 seconds: in 15
// seconds it never disappears. Once the rewriting stops the key disappears,
// not earlier than the lease of its last write allows.
func TestK8sMasterLeaseRewrite(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const key = "/registry/masterleases/10.0.0.1"
		const rewriteEvery = 2 * time.Second
		const observeFor = 15 * time.Second
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()

		start := time.Now()
		lastGrant := start
		revision := putUnderNewLease(ctx, t, c, key, 0)
		watch := c.Watch(ctx, key, clientv3.WithRev(revision+1))
		rewrite := time.NewTicker(rewriteEvery)
		defer rewrite.Stop()
		done := time.After(observeFor)

		for observing := true; observing; {
			select {
			case resp, open := <-watch:
				if !open {
					t.Fatal("watch closed while the key was observed")
				}
				if err := resp.Err(); err != nil {
					t.Fatalf("watch: %v", err)
				}
				for _, event := range resp.Events {
					if event.Type == clientv3.EventTypeDelete {
						t.Fatalf("key disappeared %s after its creation, at revision %d", time.Since(start).Round(100*time.Millisecond), event.Kv.ModRevision)
					}
				}
			case <-rewrite.C:
				lastGrant = time.Now()
				revision = putUnderNewLease(ctx, t, c, key, revision)
			case <-done:
				observing = false
			}
		}
		if kv := get(t, c, key); kv.ModRevision != revision {
			t.Errorf("key is at revision %d after %s, want %d, the last rewrite", kv.ModRevision, observeFor, revision)
		}

		events := watchEvents{watch: watch}
		event := events.next(t, leaseExpiryTimeout)
		for event.Type != clientv3.EventTypeDelete {
			// a rewrite the loop above did not get to read
			event = events.next(t, leaseExpiryTimeout)
		}
		if lived := time.Since(lastGrant); lived < leaseTTL*time.Second {
			t.Errorf("key disappeared %s after its last rewrite, want at least the %d seconds of its lease", lived, leaseTTL)
		}
		after, err := apiserver(c).Get(ctx, key, kubernetes.GetOptions{})
		if err != nil {
			t.Fatalf("get after the expiry: %v", err)
		}
		if after.KV != nil {
			t.Error("key is still stored after its delete event")
		}
	})
}
