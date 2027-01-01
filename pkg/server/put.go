package server

import (
	"bytes"
	"context"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

func (l *LimitedServer) Put(ctx context.Context, r *etcdserverpb.PutRequest) (*etcdserverpb.PutResponse, error) {
	if r.IgnoreValue {
		return nil, unsupported("ignoreValue")
	}
	if r.IgnoreLease {
		return nil, unsupported("ignoreLease")
	}

	var kv *KeyValue
	// redirect apiserver get to the substitute compact revision key
	// response is fixed up in toKV()
	if bytes.Equal(r.Key, compactRevKey) {
		r.Key = compactRevAPI
	}

	key := string(r.Key)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		rev, err := l.backend.Create(ctx, key, r.Value, r.Lease)
		if err != ErrKeyExists {
			if err != nil {
				return nil, err
			}
			return &etcdserverpb.PutResponse{
				Header: &etcdserverpb.ResponseHeader{Revision: rev},
			}, nil
		}

		rev, kv, err = l.backend.Get(ctx, key, rev, false)
		if err != nil {
			return nil, err
		}
		if kv == nil {
			continue
		}

		var updated bool
		rev, _, updated, err = l.backend.Update(ctx, key, r.Value, kv.ModRevision, r.Lease)
		if err != nil {
			return nil, err
		}
		if !updated {
			continue
		}
		if !r.PrevKv {
			kv = nil
		}
		return &etcdserverpb.PutResponse{
			Header: &etcdserverpb.ResponseHeader{Revision: rev},
			PrevKv: toKV(kv),
		}, nil
	}
}
