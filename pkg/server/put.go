package server

import (
	"bytes"
	"context"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

// A backend can implement unconditional Put directly and return the value it replaced.
type putBackend interface {
	Put(ctx context.Context, key string, value []byte, lease int64, prevKV bool) (int64, *KeyValue, error)
}

func (l *LimitedServer) Put(ctx context.Context, r *etcdserverpb.PutRequest) (*etcdserverpb.PutResponse, error) {
	if r.IgnoreValue {
		return nil, unsupported("ignoreValue")
	}
	if r.IgnoreLease {
		return nil, unsupported("ignoreLease")
	}

	// redirect apiserver get to the substitute compact revision key
	// response is fixed up in toKV()
	if bytes.Equal(r.Key, compactRevKey) {
		r.Key = compactRevAPI
	}

	key := string(r.Key)
	var (
		rev int64
		kv  *KeyValue
		err error
	)
	if b, ok := l.backend.(putBackend); ok {
		rev, kv, err = b.Put(ctx, key, r.Value, r.Lease, r.PrevKv)
	} else {
		rev, kv, err = l.put(ctx, key, r.Value, r.Lease, r.PrevKv)
	}

	return &etcdserverpb.PutResponse{
		Header: &etcdserverpb.ResponseHeader{Revision: rev},
		PrevKv: toKV(kv),
	}, err
}

func (l *LimitedServer) put(ctx context.Context, key string, value []byte, lease int64, prevKV bool) (int64, *KeyValue, error) {
	for ctx.Err() == nil {
		rev, err := l.backend.Create(ctx, key, value, lease)
		if err != ErrKeyExists {
			return rev, nil, err
		}

		_, previous, err := l.backend.Get(ctx, key, 0, !prevKV)
		if err != nil {
			return 0, nil, err
		}
		if previous == nil {
			continue // Deleted after Create observed the key.
		}

		rev, _, updated, err := l.backend.Update(ctx, key, value, previous.ModRevision, lease)
		if err != nil {
			return 0, nil, err
		}
		if updated {
			if !prevKV {
				previous = nil
			}
			return rev, previous, nil
		}
		// Another writer won the compare. Only a successful update replaces previous.
	}
	return 0, nil, ctx.Err()
}
