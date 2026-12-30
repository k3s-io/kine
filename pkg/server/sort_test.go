package server

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// hugeBackend holds the given number of keys in every range and records how
// many of them were read.
type hugeBackend struct {
	Backend
	keys int64
	read int64
	// the SQL drivers ignore the limit when all keys are listed
	ignoresLimit bool
}

func (b *hugeBackend) List(_ context.Context, _, _ string, limit, _ int64, _ bool) (int64, []*KeyValue, error) {
	b.read = b.keys
	if limit > 0 && !b.ignoresLimit {
		b.read = min(b.read, limit)
	}
	kvs := make([]*KeyValue, b.read)
	for i := range kvs {
		kvs[i] = &KeyValue{Key: fmt.Sprintf("/a/%05d", i), CreateRevision: int64(i + 1)}
	}
	return b.keys, kvs, nil
}

func keyNames(kvs []*KeyValue) []string {
	names := make([]string, 0, len(kvs))
	for _, kv := range kvs {
		names = append(names, kv.Key)
	}
	return names
}

// Keys created after the given revision are dropped, a key created at the
// revision itself stays.
func TestPruneByRevision(t *testing.T) {
	kvs := []*KeyValue{
		{Key: "a", CreateRevision: 9},
		{Key: "b", CreateRevision: 3, ModRevision: 20},
		{Key: "c", CreateRevision: 5},
	}
	tests := []struct {
		name string
		max  int64
		want []string
	}{
		{"no filter", 0, []string{"a", "b", "c"}},
		{"between", 6, []string{"b", "c"}},
		{"at a create revision", 5, []string{"b", "c"}},
		{"right below a create revision", 4, []string{"b"}},
		{"below all", 2, []string{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := keyNames(pruneByRevision(slices.Clone(kvs), tt.max)); !slices.Equal(got, tt.want) {
				t.Errorf("keys = %q, want %q", got, tt.want)
			}
		})
	}
}

// Keys are ordered by create revision, ascending or descending; keys with the
// same create revision are ordered by name.
func TestSortKVs(t *testing.T) {
	kvs := []*KeyValue{
		{Key: "d", CreateRevision: 7},
		{Key: "a", CreateRevision: 9},
		{Key: "c", CreateRevision: 3},
		{Key: "b", CreateRevision: 7},
	}
	tests := []struct {
		name  string
		order etcdserverpb.RangeRequest_SortOrder
		want  []string
	}{
		{"ascending", etcdserverpb.RangeRequest_ASCEND, []string{"c", "b", "d", "a"}},
		{"descending", etcdserverpb.RangeRequest_DESCEND, []string{"a", "b", "d", "c"}},
		{"no order given is ascending", etcdserverpb.RangeRequest_NONE, []string{"c", "b", "d", "a"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := slices.Clone(kvs)
			sortKVs(got, tt.order)
			if names := keyNames(got); !slices.Equal(names, tt.want) {
				t.Errorf("order = %q, want %q", names, tt.want)
			}
		})
	}
}

// Sorting by key, version, mod revision or value, and filtering by mod
// revision or by the least create revision, are refused as before.
func TestRangeUnsupportedSortStillRejected(t *testing.T) {
	const (
		none    = etcdserverpb.RangeRequest_NONE
		ascend  = etcdserverpb.RangeRequest_ASCEND
		descend = etcdserverpb.RangeRequest_DESCEND
	)
	tests := []struct {
		name    string
		request *etcdserverpb.RangeRequest
		field   string
	}{
		{"by key, descending", &etcdserverpb.RangeRequest{SortTarget: etcdserverpb.RangeRequest_KEY, SortOrder: descend}, "sortOrder"},
		{"by version", &etcdserverpb.RangeRequest{SortTarget: etcdserverpb.RangeRequest_VERSION, SortOrder: ascend}, "sortOrder"},
		{"by mod revision", &etcdserverpb.RangeRequest{SortTarget: etcdserverpb.RangeRequest_MOD, SortOrder: descend}, "sortOrder"},
		{"by value", &etcdserverpb.RangeRequest{SortTarget: etcdserverpb.RangeRequest_VALUE, SortOrder: ascend}, "sortOrder"},
		{"by mod revision, no order", &etcdserverpb.RangeRequest{SortTarget: etcdserverpb.RangeRequest_MOD, SortOrder: none}, "sortTarget"},
		{"greatest mod revision", &etcdserverpb.RangeRequest{MaxModRevision: 5}, "maxModRevision"},
		{"least mod revision", &etcdserverpb.RangeRequest{MinModRevision: 5}, "minModRevision"},
		{"least create revision", &etcdserverpb.RangeRequest{MinCreateRevision: 5}, "minCreateRevision"},
		{"serializable", &etcdserverpb.RangeRequest{Serializable: true}, "serializable"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.request.Key, tt.request.RangeEnd = []byte("/a/"), []byte("/a0")
			// no backend: a request that is let through panics
			_, err := New(nil, nil, "", 0, "").Range(t.Context(), tt.request)
			if want := unsupported(tt.field); !errors.Is(err, want) {
				t.Errorf("error = %v, want %v", err, want)
			}
		})
	}
}

// A sorted range over more than 10000 keys is refused with
// ResourceExhausted instead of being read into memory.
func TestListSortedRefusesHugeRange(t *testing.T) {
	tests := []struct {
		name         string
		keys         int64
		ignoresLimit bool
		code         codes.Code
	}{
		{"at the bound", 10000, false, codes.OK},
		{"above the bound", 10001, false, codes.ResourceExhausted},
		{"far above the bound", 25000, false, codes.ResourceExhausted},
		{"at the bound, limit ignored", 10000, true, codes.OK},
		{"far above the bound, limit ignored", 25000, true, codes.ResourceExhausted},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			backend := &hugeBackend{keys: tt.keys, ignoresLimit: tt.ignoresLimit}
			resp, err := New(backend, nil, "", 0, "").Range(t.Context(), &etcdserverpb.RangeRequest{
				Key:        []byte("/a/"),
				RangeEnd:   []byte("/a0"),
				Limit:      1,
				SortOrder:  etcdserverpb.RangeRequest_ASCEND,
				SortTarget: etcdserverpb.RangeRequest_CREATE,
			})
			if status.Code(err) != tt.code {
				t.Fatalf("error = %v, want code %s", err, tt.code)
			}
			if tt.code == codes.OK && (resp.Count != tt.keys || !resp.More) {
				t.Errorf("count %d, more %t, want %d and true", resp.Count, resp.More, tt.keys)
			}
			if !tt.ignoresLimit && backend.read > 10001 {
				t.Errorf("read %d keys into memory, want no more than 10001", backend.read)
			}
		})
	}
}

// Backends cannot list all keys at an earlier revision, the SQL ones answer
// with no keys: a sorted or filtered range of that kind is refused, not
// answered as if there were none.
func TestListSortedRefusesAllKeysAtRevision(t *testing.T) {
	all := []byte{0}
	tests := []struct {
		name    string
		request *etcdserverpb.RangeRequest
		code    codes.Code
	}{
		{"sorted at a revision", &etcdserverpb.RangeRequest{SortTarget: etcdserverpb.RangeRequest_CREATE, Revision: 2}, codes.Unimplemented},
		{"filtered at a revision", &etcdserverpb.RangeRequest{MaxCreateRevision: 1, Revision: 2}, codes.Unimplemented},
		{"sorted at the present", &etcdserverpb.RangeRequest{SortTarget: etcdserverpb.RangeRequest_CREATE}, codes.OK},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.request.Key, tt.request.RangeEnd = all, all
			_, err := New(&hugeBackend{keys: 3}, nil, "", 0, "").Range(t.Context(), tt.request)
			if status.Code(err) != tt.code {
				t.Errorf("error = %v, want code %s", err, tt.code)
			}
		})
	}
}
