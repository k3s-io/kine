package server

import (
	"context"
	"testing"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

type putConflictBackend struct {
	Backend
	revision int64
	updates  int
}

func (b *putConflictBackend) Create(context.Context, string, []byte, int64) (int64, error) {
	return b.revision, ErrKeyExists
}

func (b *putConflictBackend) Get(_ context.Context, key string, _ int64, _ bool) (int64, *KeyValue, error) {
	return b.revision, &KeyValue{Key: key, ModRevision: b.revision}, nil
}

func (b *putConflictBackend) Update(_ context.Context, key string, _ []byte, revision, _ int64) (int64, *KeyValue, bool, error) {
	b.updates++
	b.revision++
	// The first compare loses to an intervening update.
	return b.revision, &KeyValue{Key: key, ModRevision: b.revision}, b.updates > 1 && revision == b.revision-1, nil
}

func TestPutRetriesFailedCompare(t *testing.T) {
	backend := &putConflictBackend{revision: 1}
	s := &LimitedServer{backend: backend}
	resp, err := s.Put(t.Context(), &etcdserverpb.PutRequest{Key: []byte("k"), Value: []byte("v"), PrevKv: true})
	if err != nil {
		t.Fatal(err)
	}
	if backend.updates != 2 || resp.Header.Revision != 3 || resp.PrevKv == nil || resp.PrevKv.ModRevision != 2 {
		t.Fatalf("after %d update attempts, got response %v", backend.updates, resp)
	}
}
