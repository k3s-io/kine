package server_test

import (
	"context"
	"sync"
	"testing"

	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/drivers/memory"
	"github.com/k3s-io/kine/pkg/server"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

// racingBackend lets another client update the key right before our own update,
// as can happen when two apiservers run the compact transaction at the same time.
type racingBackend struct {
	server.Backend
	raced bool
}

func (b *racingBackend) Update(ctx context.Context, key string, value []byte, revision, lease int64) (int64, *server.KeyValue, bool, error) {
	if !b.raced {
		b.raced = true
		if _, _, _, err := b.Backend.Update(ctx, key, server.EncodeVersion(2, []byte("200")), revision, lease); err != nil {
			return 0, nil, false, err
		}
	}
	return b.Backend.Update(ctx, key, value, revision, lease)
}

func compactTxn(version int64, value string) *etcdserverpb.TxnRequest {
	key := []byte("compact_rev_key")
	return &etcdserverpb.TxnRequest{
		Compare: []*etcdserverpb.Compare{{
			Key:         key,
			Target:      etcdserverpb.Compare_VERSION,
			Result:      etcdserverpb.Compare_EQUAL,
			TargetUnion: &etcdserverpb.Compare_Version{Version: version},
		}},
		Success: []*etcdserverpb.RequestOp{{Request: &etcdserverpb.RequestOp_RequestPut{RequestPut: &etcdserverpb.PutRequest{Key: key, Value: []byte(value)}}}},
		Failure: []*etcdserverpb.RequestOp{{Request: &etcdserverpb.RequestOp_RequestRange{RequestRange: &etcdserverpb.RangeRequest{Key: key}}}},
	}
}

func TestCompactTxnLostRace(t *testing.T) {
	ctx := t.Context()
	_, mem, err := memory.New(ctx, &sync.WaitGroup{}, &drivers.Config{})
	if err != nil {
		t.Fatal(err)
	}
	backend := &racingBackend{Backend: mem}
	kv := server.New(backend, nil, "memory", 0, "")

	if resp, err := kv.Txn(ctx, compactTxn(0, "100")); err != nil || !resp.Succeeded {
		t.Fatalf("first compact txn: succeeded=%v err=%v", resp.GetSucceeded(), err)
	}

	resp, err := kv.Txn(ctx, compactTxn(1, "150"))
	if err != nil {
		t.Fatal(err)
	}
	if resp.Succeeded {
		t.Fatal("compact txn reported success although another client updated the key first")
	}
	got := resp.Responses[0].GetResponseRange().Kvs[0]
	if got.Version != 2 || string(got.Value) != "200" {
		t.Fatalf("expected version 2 with value 200, got version %d with value %q", got.Version, got.Value)
	}
}
