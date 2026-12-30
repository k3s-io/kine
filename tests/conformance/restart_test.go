package conformance

import (
	"fmt"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// A key under an old lease number is written after 1100 keys that sort before it, and the server
// is restarted: the key still disappears after its time to live. Only kine: it
// finds the leased keys again by listing all keys, which etcd does not do.
func TestLeasedKeyExpiresAfterRestart(t *testing.T) {
	t.Parallel()
	target := currentTarget(t)
	if target == targetEtcd {
		t.Skip("restarts kine")
	}

	const key = "talos:v1:mutex/owner"
	const otherKeys = 1100 // more than the page kine lists the leased keys by
	const ttl = 10         // seconds; long enough to outlive the restart

	backend := kineBackend(t, target)
	endpoints, stop := runKine(t, backend)
	before := connect(t, target, endpoints)
	for i := range otherKeys {
		put(t, before, fmt.Sprintf("/a/%04d", i), "value")
	}
	// a lease number nobody granted: the time to live itself
	if _, err := before.Put(requestContext(t), key, "held", clientv3.WithLease(ttl)); err != nil {
		t.Fatalf("put %s: %v", key, err)
	}
	before.Close()
	stop()

	endpoints, _ = runKine(t, backend)
	after := connect(t, target, endpoints)
	written := get(t, after, key) // not expired before the restart

	events := watchEvents{watch: after.Watch(t.Context(), key, clientv3.WithRev(written.ModRevision+1))}
	event := events.next(t, ttl*time.Second+leaseExpiryTimeout)
	if event.Type != clientv3.EventTypeDelete || string(event.Kv.Key) != key {
		t.Errorf("event = %s of %s, want DELETE of %s", event.Type, event.Kv.Key, key)
	}
}
