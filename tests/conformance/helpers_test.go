package conformance

import (
	"context"
	"slices"
	"strconv"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/kubernetes"
)

// requestContext returns a context for requests that have to be answered
// right away.
func requestContext(t testing.TB) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), requestTimeout)
	t.Cleanup(cancel)
	return ctx
}

// apiserver returns the client kube-apiserver talks to its storage with.
func apiserver(c *clientv3.Client) kubernetes.Interface {
	return kubernetes.Client{Client: c}
}

// put writes the key and returns the revision of the write.
func put(t testing.TB, c *clientv3.Client, key, value string) int64 {
	t.Helper()
	resp, err := c.Put(requestContext(t), key, value)
	if err != nil {
		t.Fatalf("put %s: %v", key, err)
	}
	return resp.Header.Revision
}

// get returns the key, which has to exist.
func get(t testing.TB, c *clientv3.Client, key string) *mvccpb.KeyValue {
	t.Helper()
	resp, err := c.Get(requestContext(t), key)
	if err != nil {
		t.Fatalf("get %s: %v", key, err)
	}
	if len(resp.Kvs) != 1 {
		t.Fatalf("get %s: %d keys, want 1", key, len(resp.Kvs))
	}
	return resp.Kvs[0]
}

// checkRange ranges over the key with the options and checks the names of the
// returned keys, in order.
func checkRange(t testing.TB, c *clientv3.Client, key string, want []string, opts ...clientv3.OpOption) *clientv3.GetResponse {
	t.Helper()
	resp, err := c.Get(requestContext(t), key, opts...)
	if err != nil {
		t.Fatalf("range over %s: %v", key, err)
	}
	var got []string
	for _, kv := range resp.Kvs {
		got = append(got, string(kv.Key))
	}
	if !slices.Equal(got, want) {
		t.Fatalf("range over %s: keys %q, want %q", key, got, want)
	}
	return resp
}

// remove deletes the key the way kube-apiserver does, by its mod revision,
// and returns the revision of the delete.
func remove(t testing.TB, c *clientv3.Client, key string) int64 {
	t.Helper()
	modRevision := get(t, c, key).ModRevision
	resp, err := apiserver(c).OptimisticDelete(requestContext(t), key, modRevision, kubernetes.DeleteOptions{})
	if err != nil {
		t.Fatalf("delete %s: %v", key, err)
	}
	if !resp.Succeeded {
		t.Fatalf("delete %s at revision %d did not succeed", key, modRevision)
	}
	return resp.Revision
}

// compact drops the history before the revision the way kube-apiserver does:
// it records the revision under its bookkeeping key, then asks for the
// compaction.
func compact(t testing.TB, c *clientv3.Client, revision int64) {
	t.Helper()
	const bookkeepingKey = "compact_rev_key"

	ctx := requestContext(t)
	var version int64
	for {
		resp, err := c.Txn(ctx).
			If(clientv3.Compare(clientv3.Version(bookkeepingKey), "=", version)).
			Then(clientv3.OpPut(bookkeepingKey, strconv.FormatInt(revision, 10))).
			Else(clientv3.OpGet(bookkeepingKey)).
			Commit()
		if err != nil {
			t.Fatalf("recording the compact revision %d: %v", revision, err)
		}
		if resp.Succeeded {
			break
		}
		stored := resp.Responses[0].GetResponseRange().Kvs
		if len(stored) != 1 || stored[0].Version == version {
			t.Fatalf("recording the compact revision %d: version %d refused, stored keys %v", revision, version, stored)
		}
		version = stored[0].Version
	}
	if _, err := c.Compact(ctx, revision); err != nil {
		t.Fatalf("compacting to revision %d: %v", revision, err)
	}
}

// watchEvents hands out the events of a watch one at a time.
type watchEvents struct {
	watch   clientv3.WatchChan
	pending []*clientv3.Event
}

// next returns the next event, failing the test when the watch ends or
// nothing comes in time.
func (w *watchEvents) next(t testing.TB, timeout time.Duration) *clientv3.Event {
	t.Helper()
	deadline := time.After(timeout)
	for len(w.pending) == 0 {
		select {
		case resp, open := <-w.watch:
			if !open {
				t.Fatal("watch closed while waiting for an event")
			}
			if err := resp.Err(); err != nil {
				t.Fatalf("watch failed while waiting for an event: %v", err)
			}
			w.pending = resp.Events
		case <-deadline:
			t.Fatalf("no watch event in %s", timeout)
		}
	}
	event := w.pending[0]
	w.pending = w.pending[1:]
	return event
}
