package conformance

import (
	"errors"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// A key is read, then deleted, and only then a watch of that single key is
// opened from the revision of the read header: the watch delivers the delete
// event, with a revision greater than the one it started from.
func TestWatchKeyFromRevisionSeesDelete(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const key = "/conformance/lock/owner"

		put(t, c, key, "held")
		// a later write of another key: the read revision is past the last
		// write of the watched key, so the delete is the only event to come
		put(t, c, "/conformance/lock/waiter", "waiting")
		read, err := c.Get(requestContext(t), key)
		if err != nil {
			t.Fatalf("get %s: %v", key, err)
		}
		from := read.Header.Revision
		deleted := remove(t, c, key)

		events := watchEvents{watch: c.Watch(requestContext(t), key, clientv3.WithRev(from))}
		event := events.next(t, requestTimeout)
		if event.Type != clientv3.EventTypeDelete || string(event.Kv.Key) != key {
			t.Fatalf("first event = %s of %s, want DELETE of %s", event.Type, event.Kv.Key, key)
		}
		if event.Kv.ModRevision != deleted || deleted <= from {
			t.Errorf("delete event revision = %d, want %d, the revision of the delete, greater than %d", event.Kv.ModRevision, deleted, from)
		}
	})
}

// A key is written several times and the history is compacted past its first
// write: a watch opened from the revision of the first write is cancelled
// with the compaction error and the revision the history was compacted to.
func TestWatchCompactedRevisionFails(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const key = "/conformance/compacted"

		first := put(t, c, key, "one")
		put(t, c, key, "two")
		third := put(t, c, key, "three")
		put(t, c, key, "four")
		compact(t, c, third)

		watch := c.Watch(requestContext(t), key, clientv3.WithRev(first))
		select {
		case resp := <-watch:
			if !errors.Is(resp.Err(), rpctypes.ErrCompacted) {
				t.Fatalf("watch from a compacted revision: error %v with %d events, want %v", resp.Err(), len(resp.Events), rpctypes.ErrCompacted)
			}
			if !resp.Canceled {
				t.Error("watch from a compacted revision is not cancelled")
			}
			if resp.CompactRevision != third {
				t.Errorf("compact revision = %d, want %d, the revision the history was compacted to", resp.CompactRevision, third)
			}
		case <-time.After(requestTimeout):
			t.Fatalf("watch from a compacted revision: no answer in %s", requestTimeout)
		}
	})
}
