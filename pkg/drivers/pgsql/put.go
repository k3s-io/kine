package pgsql

import (
	"context"

	"github.com/k3s-io/kine/pkg/logstructured"
	"github.com/k3s-io/kine/pkg/server"
)

type postgresBackend struct {
	*logstructured.LogStructured
	log logstructured.Log
}

func (b *postgresBackend) Put(ctx context.Context, key string, value []byte, lease int64, prevKV bool) (int64, *server.KeyValue, error) {
	event := &server.Event{
		Create: true,
		KV:     &server.KeyValue{Key: key, Value: value, Lease: lease},
	}
	for {
		rev, err := b.log.Append(ctx, event)
		if err != nil {
			return 0, nil, server.NewErrSQLInsertFailed(err)
		}
		if rev != 0 {
			if prevKV && !event.Create {
				return rev, event.PrevKV, nil
			}
			return rev, nil, nil
		}

		// The compare in Append lost. Its next attempt must name the newest
		// revision, including a tombstone when recreating a deleted key.
		batch, err := b.log.List(ctx, key, "", 1, 0, true, !prevKV)
		if err != nil {
			return 0, nil, err
		}
		event.Create = true
		event.PrevKV = nil
		if len(batch.Events) != 0 && batch.Events[0].KV.Key == key {
			latest := batch.Events[0]
			event.Create = latest.Delete
			event.PrevKV = latest.KV
		}
	}
}
