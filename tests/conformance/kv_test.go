package conformance

import (
	"errors"
	"testing"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// A key is written and read back: the value is the written one, the create
// and mod revisions equal the revision of the write. A second write gives a
// greater mod revision, equal to the revision of that write.
func TestPutGetSingleKey(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const key = "/conformance/single"

		first := put(t, c, key, "one")
		kv := get(t, c, key)
		if string(kv.Value) != "one" {
			t.Errorf("value = %q, want %q", kv.Value, "one")
		}
		if first <= 0 || kv.CreateRevision != first || kv.ModRevision != first {
			t.Errorf("after the first write: create revision %d, mod revision %d, want both %d, the revision of the write", kv.CreateRevision, kv.ModRevision, first)
		}

		second := put(t, c, key, "two")
		kv = get(t, c, key)
		if string(kv.Value) != "two" {
			t.Errorf("value = %q, want %q", kv.Value, "two")
		}
		if second <= first || kv.ModRevision != second {
			t.Errorf("after the second write: mod revision %d, want %d, greater than %d", kv.ModRevision, second, first)
		}
	})
}

// A key is written twice: the create revision after the second write is the
// one of the first write, the mod revision is greater.
func TestCreateRevisionSurvivesUpdate(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const key = "/conformance/updated"

		created := put(t, c, key, "one")
		put(t, c, key, "two")

		kv := get(t, c, key)
		if kv.CreateRevision != created {
			t.Errorf("create revision = %d after an update, want %d", kv.CreateRevision, created)
		}
		if kv.ModRevision <= created {
			t.Errorf("mod revision = %d after an update, want greater than %d", kv.ModRevision, created)
		}
	})
}

// A key is written, deleted and written again: the create revision of the
// new key is greater than that of the old one and equals its mod revision.
func TestCreateRevisionNewAfterRecreate(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const key = "/conformance/recreated"

		put(t, c, key, "one")
		deleted := remove(t, c, key)
		recreated := put(t, c, key, "two")

		kv := get(t, c, key)
		if kv.CreateRevision != recreated || kv.CreateRevision <= deleted {
			t.Errorf("create revision = %d after a recreate, want %d, greater than %d of the delete", kv.CreateRevision, recreated, deleted)
		}
		if kv.ModRevision != kv.CreateRevision {
			t.Errorf("mod revision = %d, want the create revision %d", kv.ModRevision, kv.CreateRevision)
		}
	})
}

// A key is written three times: its version is 1, 2 and 3.
func TestKeyVersionCountsWrites(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const key = "/conformance/versioned"

		for want := int64(1); want <= 3; want++ {
			put(t, c, key, "value")
			if got := get(t, c, key).Version; got != want {
				t.Fatalf("version = %d after write %d, want %d", got, want, want)
			}
		}
	})
}

// Three keys are created in the order b, a, c: sorted by create revision
// with a limit of one, the ascending range returns b and the descending
// range returns c.
func TestRangeSortByCreateRevision(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const prefix = "/conformance/queue/"

		for _, name := range []string{"b", "a", "c"} {
			put(t, c, prefix+name, name)
		}

		checkRange(t, c, prefix, []string{prefix + "b"}, clientv3.WithFirstCreate()...)
		checkRange(t, c, prefix, []string{prefix + "c"}, clientv3.WithLastCreate()...)
	})
}

// Three keys are created one after another: the newest key with a create
// revision not above that of the second key is the second key, and nothing
// is returned for a revision below the first one.
func TestRangeMaxCreateRevision(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const prefix = "/conformance/waiting/"

		first := put(t, c, prefix+"c", "first")
		second := put(t, c, prefix+"a", "second")
		put(t, c, prefix+"b", "third")

		newestUpTo := func(revision int64) []clientv3.OpOption {
			return append(clientv3.WithLastCreate(), clientv3.WithMaxCreateRev(revision))
		}
		resp := checkRange(t, c, prefix, []string{prefix + "a"}, newestUpTo(second)...)
		if !resp.More || resp.Count != 3 {
			t.Errorf("up to the second key: more %t, count %d, want true and 3: the filter does not change the count", resp.More, resp.Count)
		}
		checkRange(t, c, prefix, nil, newestUpTo(first-1)...)
	})
}

// A range of three keys with a limit of one, sorted by create revision or not,
// returns one key, more is true and the count is 3.
func TestRangeCountWithLimit(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const prefix = "/conformance/counted/"

		for _, name := range []string{"b", "a", "c"} {
			put(t, c, prefix+name, name)
		}

		resp := checkRange(t, c, prefix, []string{prefix + "b"}, clientv3.WithFirstCreate()...)
		if !resp.More || resp.Count != 3 {
			t.Errorf("limit below the number of keys: more %t, count %d, want true and 3", resp.More, resp.Count)
		}

		resp = checkRange(t, c, prefix, []string{prefix + "b", prefix + "a", prefix + "c"},
			clientv3.WithPrefix(), clientv3.WithSort(clientv3.SortByCreateRevision, clientv3.SortAscend), clientv3.WithLimit(3))
		if resp.More || resp.Count != 3 {
			t.Errorf("limit equal to the number of keys: more %t, count %d, want false and 3", resp.More, resp.Count)
		}

		resp = checkRange(t, c, prefix, []string{prefix + "a"}, clientv3.WithPrefix(), clientv3.WithLimit(1))
		if !resp.More || resp.Count != 3 {
			t.Errorf("not sorted: more %t, count %d, want true and 3", resp.More, resp.Count)
		}

		resp = checkRange(t, c, prefix, nil, append(clientv3.WithFirstCreate(), clientv3.WithCountOnly())...)
		if resp.Count != 3 {
			t.Errorf("count only: count %d, want 3", resp.Count)
		}
	})
}

// A range sorted by create revision is read at an earlier revision: a key
// deleted since is returned, a key created since is not.
func TestRangeSortAtRevision(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const prefix = "/conformance/earlier/"

		put(t, c, prefix+"b", "first")
		earlier := put(t, c, prefix+"a", "second")
		put(t, c, prefix+"c", "third")
		remove(t, c, prefix+"b")

		sorted := []clientv3.OpOption{clientv3.WithPrefix(), clientv3.WithSort(clientv3.SortByCreateRevision, clientv3.SortAscend)}
		checkRange(t, c, prefix, []string{prefix + "b", prefix + "a"}, append(sorted, clientv3.WithRev(earlier))...)
		checkRange(t, c, prefix, []string{prefix + "a", prefix + "c"}, sorted...)
	})
}

// Three keys created out of the order of their names are filtered by create
// revision without a sort: the keys left are in the order of their names.
func TestRangeMaxCreateRevisionUnsorted(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const prefix = "/conformance/unsorted/"

		put(t, c, prefix+"c", "first")
		second := put(t, c, prefix+"a", "second")
		put(t, c, prefix+"b", "third")

		checkRange(t, c, prefix, []string{prefix + "a", prefix + "c"}, clientv3.WithPrefix(), clientv3.WithMaxCreateRev(second))
	})
}

// A single key is read with a filter by create revision: it is returned for
// its own create revision and left out for a smaller one. The count is 1 in
// both cases.
func TestGetMaxCreateRevision(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const key = "/conformance/filtered"

		created := put(t, c, key, "one")
		put(t, c, key, "two")

		for _, tt := range []struct {
			max  int64
			want []string
		}{
			{created, []string{key}},
			{created - 1, nil},
		} {
			if resp := checkRange(t, c, key, tt.want, clientv3.WithMaxCreateRev(tt.max)); resp.Count != 1 {
				t.Errorf("up to revision %d: count %d, want 1", tt.max, resp.Count)
			}
		}
	})
}

// A key is deleted without any condition: the answer says one key was
// deleted, the key is gone and a watch gets the delete event.
func TestDeleteSingleKey(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const key = "/conformance/released"

		put(t, c, key, "one")
		written := put(t, c, key, "two")
		events := watchEvents{watch: c.Watch(requestContext(t), key, clientv3.WithRev(written+1))}

		resp, err := c.Delete(requestContext(t), key)
		if err != nil {
			t.Fatalf("delete %s: %v", key, err)
		}
		if resp.Deleted != 1 || len(resp.PrevKvs) != 0 {
			t.Errorf("deleted %d keys, previous values %v, want 1 and none", resp.Deleted, resp.PrevKvs)
		}
		if resp.Header.Revision <= written {
			t.Errorf("revision of the delete = %d, want greater than %d of the last write", resp.Header.Revision, written)
		}
		checkRange(t, c, key, nil)

		event := events.next(t, requestTimeout)
		if event.Type != clientv3.EventTypeDelete || string(event.Kv.Key) != key || event.Kv.ModRevision != resp.Header.Revision {
			t.Errorf("event = %s of %s at revision %d, want DELETE of %s at %d", event.Type, event.Kv.Key, event.Kv.ModRevision, key, resp.Header.Revision)
		}
	})
}

// A key that does not exist is deleted: no key is reported as deleted, and
// there is no error.
func TestDeleteMissingKey(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const key = "/conformance/missing"

		checkMissing := func(state string) {
			t.Helper()
			resp, err := c.Delete(requestContext(t), key, clientv3.WithPrevKV())
			if err != nil {
				t.Fatalf("delete of a key %s: %v", state, err)
			}
			if resp.Deleted != 0 || len(resp.PrevKvs) != 0 {
				t.Errorf("delete of a key %s: deleted %d keys, previous values %v, want none", state, resp.Deleted, resp.PrevKvs)
			}
		}
		checkMissing("never written")
		put(t, c, key, "one")
		remove(t, c, key)
		checkMissing("already deleted")
	})
}

// A key is deleted with a request for its previous value: the answer holds
// the key as it was before the delete.
func TestDeleteReturnsPreviousValue(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const key = "/conformance/previous"

		created := put(t, c, key, "one")
		written := put(t, c, key, "two")

		resp, err := c.Delete(requestContext(t), key, clientv3.WithPrevKV())
		if err != nil {
			t.Fatalf("delete %s: %v", key, err)
		}
		if resp.Deleted != 1 || len(resp.PrevKvs) != 1 {
			t.Fatalf("deleted %d keys, previous values %v, want one of each", resp.Deleted, resp.PrevKvs)
		}
		previous := resp.PrevKvs[0]
		if string(previous.Key) != key || string(previous.Value) != "two" || previous.CreateRevision != created || previous.ModRevision != written {
			t.Errorf("previous value = %v, want %s = two, created at %d, written at %d", previous, key, created, written)
		}
	})
}

// A delete without a key is refused, and the keys of others stay.
func TestDeleteEmptyKeyRefused(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const key = "/conformance/bystander"

		put(t, c, key, "one")
		if _, err := c.Delete(requestContext(t), ""); !errors.Is(err, rpctypes.ErrEmptyKey) {
			t.Errorf("delete of an empty key: error %v, want %v", err, rpctypes.ErrEmptyKey)
		}
		get(t, c, key)
	})
}

// The bookkeeping key of kube-apiserver is deleted like any other key, and
// the history stays compacted to the same revision.
func TestDeleteBookkeepingKey(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const key = "/conformance/history"

		first := put(t, c, key, "one")
		second := put(t, c, key, "two")
		put(t, c, key, "three")
		compact(t, c, second)

		resp, err := c.Delete(requestContext(t), "compact_rev_key")
		if err != nil {
			t.Fatalf("delete of the bookkeeping key: %v", err)
		}
		if resp.Deleted != 1 {
			t.Errorf("deleted %d keys, want 1", resp.Deleted)
		}
		checkRange(t, c, "compact_rev_key", nil)

		if kv := checkRange(t, c, key, []string{key}, clientv3.WithRev(second)).Kvs[0]; string(kv.Value) != "two" {
			t.Errorf("value at the compacted revision = %q, want %q", kv.Value, "two")
		}
		if _, err := c.Get(requestContext(t), key, clientv3.WithRev(first)); !errors.Is(err, rpctypes.ErrCompacted) {
			t.Errorf("read before the compacted revision: error %v, want %v", err, rpctypes.ErrCompacted)
		}
	})
}
