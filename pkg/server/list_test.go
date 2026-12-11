package server

import (
	"context"
	"fmt"
	"sort"
	"testing"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

// listBackend is a Backend that lists and counts a fixed set of keys, all at the same revision.
type listBackend struct {
	Backend
	keys   []string
	rev    int64
	counts int
}

func (b *listBackend) inRange(key, end string) []string {
	start := sort.SearchStrings(b.keys, key)
	stop := sort.SearchStrings(b.keys, end)
	return b.keys[start:stop]
}

func (b *listBackend) List(ctx context.Context, key, end string, limit, revision int64, keysOnly bool) (int64, []*KeyValue, error) {
	var kvs []*KeyValue
	for _, k := range b.inRange(key, end) {
		if limit > 0 && int64(len(kvs)) == limit {
			break
		}
		kvs = append(kvs, &KeyValue{Key: k, ModRevision: b.rev})
	}
	return b.rev, kvs, nil
}

func (b *listBackend) Count(ctx context.Context, key, end string, revision int64) (int64, int64, error) {
	b.counts++
	return b.rev, int64(len(b.inRange(key, end))), nil
}

func newListBackend(keys int) *listBackend {
	b := &listBackend{rev: 100}
	for i := range keys {
		b.keys = append(b.keys, fmt.Sprintf("/k/%03d", i))
	}
	return b
}

// page requests a page of up to 10 keys from the /k/ prefix, starting from key.
func page(t *testing.T, l *LimitedServer, key string, revision int64) *RangeResponse {
	t.Helper()
	resp, err := l.list(t.Context(), &etcdserverpb.RangeRequest{Key: []byte(key), RangeEnd: []byte("/k0"), Limit: 10, Revision: revision})
	if err != nil {
		t.Fatalf("list from %q failed: %v", key, err)
	}
	return resp
}

func nextKey(resp *RangeResponse) string {
	return resp.Kvs[len(resp.Kvs)-1].Key + "\x00"
}

func TestListCountsOncePerPaginatedList(t *testing.T) {
	backend := newListBackend(25)
	l := &LimitedServer{backend: backend}

	first := page(t, l, "/k/", 0)
	if len(first.Kvs) != 10 || !first.More || first.Count != 25 {
		t.Fatalf("first page: got kvs=%d more=%v count=%d", len(first.Kvs), first.More, first.Count)
	}

	second := page(t, l, nextKey(first), first.Header.Revision)
	if len(second.Kvs) != 10 || !second.More || second.Count != 15 {
		t.Fatalf("second page: got kvs=%d more=%v count=%d", len(second.Kvs), second.More, second.Count)
	}

	last := page(t, l, nextKey(second), first.Header.Revision)
	if len(last.Kvs) != 5 || last.More || last.Count != 5 {
		t.Fatalf("last page: got kvs=%d more=%v count=%d", len(last.Kvs), last.More, last.Count)
	}

	if backend.counts != 1 {
		t.Errorf("expected keys to be counted once, got %d counts", backend.counts)
	}

	// the count is only carried over to a request for the same range at the same revision
	backend.rev++
	if resp := page(t, l, nextKey(first), backend.rev); resp.Count != 15 || backend.counts != 2 {
		t.Errorf("page at new revision: got count=%d after %d counts", resp.Count, backend.counts)
	}

	// requests for only the count are always counted
	resp, err := l.list(t.Context(), &etcdserverpb.RangeRequest{Key: []byte(nextKey(first)), RangeEnd: []byte("/k0"), CountOnly: true, Revision: first.Header.Revision})
	if err != nil || resp.Count != 15 || backend.counts != 3 {
		t.Errorf("count only: got count=%d err=%v after %d counts", resp.Count, err, backend.counts)
	}
}

func TestListRecountsWhenCarriedCountIsTooLow(t *testing.T) {
	backend := newListBackend(21)
	l := &LimitedServer{backend: backend}

	first := page(t, l, "/k/", 0)
	second := page(t, l, nextKey(first), first.Header.Revision)
	if second.Count != 11 || backend.counts != 1 {
		t.Fatalf("second page: got count=%d after %d counts", second.Count, backend.counts)
	}

	// Rows may become visible at a revision that has already been listed, if they
	// are committed out of order. The single key that was expected to remain after
	// the second page cannot be right if the third page is followed by yet another.
	for i := 21; i < 40; i++ {
		backend.keys = append(backend.keys, fmt.Sprintf("/k/%03d", i))
	}
	third := page(t, l, nextKey(second), first.Header.Revision)
	if !third.More || third.Count != 20 || backend.counts != 2 {
		t.Errorf("third page: got more=%v count=%d after %d counts", third.More, third.Count, backend.counts)
	}
}

func TestListCountIncludesLateVisibleKey(t *testing.T) {
	backend := newListBackend(25)
	l := &LimitedServer{backend: backend}
	first := page(t, l, "/k/", 0)

	// A lower revision commits after the first page and becomes visible
	// inside the remaining range at the same requested revision.
	backend.keys = append(backend.keys, "/k/025")
	second := page(t, l, nextKey(first), first.Header.Revision)
	if second.Count != 16 {
		t.Fatalf("remaining range contains 16 keys, got count %d", second.Count)
	}
}
