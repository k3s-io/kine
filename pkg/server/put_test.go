package server_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/drivers/memory"
	"github.com/k3s-io/kine/pkg/server"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

type putHookBackend struct {
	server.Backend
	beforeGet func(ctx context.Context, key string)
	afterGet  func(ctx context.Context, key string)
	fired     atomic.Bool
}

func (b *putHookBackend) Get(ctx context.Context, key string, revision int64, keysOnly bool) (int64, *server.KeyValue, error) {
	if b.beforeGet != nil && b.fired.CompareAndSwap(false, true) {
		b.beforeGet(ctx, key)
	}
	rev, kv, err := b.Backend.Get(ctx, key, revision, keysOnly)
	if b.afterGet != nil && b.fired.CompareAndSwap(false, true) {
		b.afterGet(ctx, key)
	}
	return rev, kv, err
}

func newPutTestMemoryBackend(t *testing.T) server.Backend {
	t.Helper()
	_, b, err := memory.New(t.Context(), nil, &drivers.Config{DisableHealthKey: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	return b
}

func TestPutConcurrentRetry(t *testing.T) {
	t.Run("concurrent_update", func(t *testing.T) {
		ctx := t.Context()
		base := newPutTestMemoryBackend(t)
		if _, err := base.Create(ctx, "/k", []byte("v1"), 0); err != nil {
			t.Fatal(err)
		}

		hooked := &putHookBackend{
			Backend: base,
			afterGet: func(ctx context.Context, key string) {
				_, kv, err := base.Get(ctx, key, 0, false)
				if err != nil || kv == nil {
					t.Errorf("concurrent get failed: kv=%v err=%v", kv, err)
					return
				}
				if _, _, ok, err := base.Update(ctx, key, []byte("concurrent"), kv.ModRevision, 0); err != nil || !ok {
					t.Errorf("concurrent update failed: ok=%v err=%v", ok, err)
				}
			},
		}

		bridge := server.New(hooked, "http", time.Second, "3.5.0")
		resp, err := bridge.Put(ctx, &etcdserverpb.PutRequest{
			Key:    []byte("/k"),
			Value:  []byte("v2"),
			PrevKv: true,
		})
		if err != nil {
			t.Fatalf("Put returned unexpected error: %v", err)
		}
		if string(resp.GetPrevKv().GetValue()) != "concurrent" {
			t.Fatalf("Put PrevKv = %q, want \"concurrent\"", resp.GetPrevKv().GetValue())
		}

		_, got, err := base.Get(ctx, "/k", 0, false)
		if err != nil {
			t.Fatal(err)
		}
		if got == nil || string(got.Value) != "v2" {
			t.Fatalf("stored value = %v, want \"v2\"", got)
		}
	})

	t.Run("concurrent_delete_after_get", func(t *testing.T) {
		ctx := t.Context()
		base := newPutTestMemoryBackend(t)
		if _, err := base.Create(ctx, "/k", []byte("v1"), 0); err != nil {
			t.Fatal(err)
		}

		hooked := &putHookBackend{
			Backend: base,
			afterGet: func(ctx context.Context, key string) {
				if _, _, ok, err := base.Delete(ctx, key, 0); err != nil || !ok {
					t.Errorf("concurrent delete failed: ok=%v err=%v", ok, err)
				}
			},
		}

		bridge := server.New(hooked, "http", time.Second, "3.5.0")
		if _, err := bridge.Put(ctx, &etcdserverpb.PutRequest{
			Key:   []byte("/k"),
			Value: []byte("v2"),
		}); err != nil {
			t.Fatalf("Put returned unexpected error: %v", err)
		}

		_, got, err := base.Get(ctx, "/k", 0, false)
		if err != nil {
			t.Fatal(err)
		}
		if got == nil || string(got.Value) != "v2" {
			t.Fatalf("stored value = %v, want \"v2\"", got)
		}
	})

	t.Run("concurrent_delete_before_get", func(t *testing.T) {
		ctx := t.Context()
		base := newPutTestMemoryBackend(t)
		if _, err := base.Create(ctx, "/k", []byte("v1"), 0); err != nil {
			t.Fatal(err)
		}

		hooked := &putHookBackend{
			Backend: base,
			beforeGet: func(ctx context.Context, key string) {
				if _, _, ok, err := base.Delete(ctx, key, 0); err != nil || !ok {
					t.Errorf("concurrent delete failed: ok=%v err=%v", ok, err)
				}
			},
		}

		bridge := server.New(hooked, "http", time.Second, "3.5.0")
		if _, err := bridge.Put(ctx, &etcdserverpb.PutRequest{
			Key:   []byte("/k"),
			Value: []byte("v2"),
		}); err != nil {
			t.Fatalf("Put returned unexpected error: %v", err)
		}

		_, got, err := base.Get(ctx, "/k", 0, false)
		if err != nil {
			t.Fatal(err)
		}
		if got == nil || string(got.Value) != "v2" {
			t.Fatalf("stored value = %v, want \"v2\"", got)
		}
	})
}
