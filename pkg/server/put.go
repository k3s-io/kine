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
	if err := l.checkLease(ctx, r.Lease); err != nil {
		return nil, err
	}

	var kv *KeyValue
	// redirect apiserver get to the substitute compact revision key
	// response is fixed up in toKV()
	if bytes.Equal(r.Key, compactRevKey) {
		r.Key = compactRevAPI
	}

	key := string(r.Key)
	rev, err := l.backend.Create(ctx, key, r.Value, r.Lease)
	if err == ErrKeyExists {
		rev, kv, err = l.backend.Get(ctx, key, rev, false)
		if err != nil {
			return nil, err
		}
		if kv == nil {
			return nil, ErrKeyExists
		}
		rev, _, _, err = l.backend.Update(ctx, key, r.Value, kv.ModRevision, r.Lease)
		if !r.PrevKv {
			kv = nil
		}
	}

	return &etcdserverpb.PutResponse{
		Header: &etcdserverpb.ResponseHeader{Revision: rev},
		PrevKv: toKV(kv),
	}, err
}
