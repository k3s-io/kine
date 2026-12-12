package server

import (
	"context"
	"slices"

	"github.com/sirupsen/logrus"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
)

func isDelete(txn *etcdserverpb.TxnRequest) (int64, []string, bool, bool, bool) {
	// compare on mod with optional get on failure
	if len(txn.Compare) == 1 &&
		txn.Compare[0].Target == etcdserverpb.Compare_MOD &&
		txn.Compare[0].Result == etcdserverpb.Compare_EQUAL &&
		len(txn.Success) == 1 &&
		txn.Success[0].GetRequestDeleteRange() != nil {
		return txn.Compare[0].GetModRevision(), []string{string(txn.Success[0].GetRequestDeleteRange().Key)}, txn.Success[0].GetRequestDeleteRange().PrevKv, (len(txn.Failure) == 1 && txn.Failure[0].GetRequestRange() != nil), true
	}
	// bare delete with no compare
	if len(txn.Compare) == 0 &&
		len(txn.Failure) == 0 &&
		len(txn.Success) == 2 &&
		txn.Success[0].GetRequestRange() != nil &&
		txn.Success[1].GetRequestDeleteRange() != nil {
		rng := txn.Success[1].GetRequestDeleteRange()
		return 0, []string{string(rng.Key)}, rng.PrevKv, false, true
	}
	// multi key delete with no compare
	if len(txn.Compare) == 0 &&
		len(txn.Failure) == 0 &&
		len(txn.Success) > 0 {
		deletes := txn.Success
		deletes = slices.DeleteFunc(deletes, func(op *etcdserverpb.RequestOp) bool { return op.GetRequestDeleteRange() == nil })
		if l := len(deletes); l > 0 {
			keys := make([]string, l)
			for i, d := range deletes {
				keys[i] = string(d.GetRequestDeleteRange().Key)
			}
			return 0, keys, false, false, true
		}
	}
	return 0, nil, false, false, false
}

func (l *LimitedServer) delete(ctx context.Context, keys []string, revision int64, prevKV, getOnFailure bool) (*etcdserverpb.TxnResponse, error) {
	if logrus.IsLevelEnabled(logrus.TraceLevel) {
		logrus.Tracef("DELETE keys=%s, revision=%d, prevKV=%v, getOnFailure=%v", keys, revision, prevKV, getOnFailure)
	}
	if len(keys) == 1 {
		return l.deleteSingle(ctx, keys[0], revision, prevKV, getOnFailure)
	}
	return l.deleteMulti(ctx, keys)
}

func (l *LimitedServer) deleteSingle(ctx context.Context, key string, revision int64, prevKV, getOnFailure bool) (*etcdserverpb.TxnResponse, error) {
	rev, kv, ok, err := l.backend.Delete(ctx, key, revision)
	if err != nil {
		return nil, err
	}

	var kvs []*mvccpb.KeyValue

	if !ok {
		var responses []*etcdserverpb.ResponseOp
		if getOnFailure {
			kvs = toKVs(kv)
			responses = append(responses, &etcdserverpb.ResponseOp{
				Response: &etcdserverpb.ResponseOp_ResponseRange{
					ResponseRange: &etcdserverpb.RangeResponse{
						Header: &etcdserverpb.ResponseHeader{Revision: rev},
						Kvs:    kvs,
						Count:  int64(len(kvs)),
					},
				},
			})
		}
		return &etcdserverpb.TxnResponse{
			Header:    &etcdserverpb.ResponseHeader{Revision: rev},
			Responses: responses,
			Succeeded: false,
		}, nil
	}

	if prevKV {
		rev, kv, err = l.backend.Get(ctx, kv.Key, kv.ModRevision-1, false)
		if err != nil {
			return nil, err
		}
		kvs = toKVs(kv)
	}

	return &etcdserverpb.TxnResponse{
		Header: &etcdserverpb.ResponseHeader{Revision: rev},
		Responses: []*etcdserverpb.ResponseOp{
			{
				Response: &etcdserverpb.ResponseOp_ResponseDeleteRange{
					ResponseDeleteRange: &etcdserverpb.DeleteRangeResponse{
						Header:  &etcdserverpb.ResponseHeader{Revision: rev},
						PrevKvs: kvs,
						Deleted: 1,
					},
				},
			},
		},
		Succeeded: true,
	}, nil
}

func (l *LimitedServer) deleteMulti(ctx context.Context, keys []string) (*etcdserverpb.TxnResponse, error) {
	responses := make([]*etcdserverpb.ResponseOp, len(keys))
	var header *etcdserverpb.ResponseHeader
	for i, key := range keys {
		var deleted int64
		rev, _, ok, err := l.backend.Delete(ctx, key, 0)
		if err != nil {
			return nil, err
		}
		if ok {
			deleted = 1
		}
		header = &etcdserverpb.ResponseHeader{Revision: rev}
		responses[i] = &etcdserverpb.ResponseOp{
			Response: &etcdserverpb.ResponseOp_ResponseDeleteRange{
				ResponseDeleteRange: &etcdserverpb.DeleteRangeResponse{
					Header:  header,
					Deleted: deleted,
				},
			},
		}
	}
	return &etcdserverpb.TxnResponse{
		Header:    header,
		Responses: responses,
		Succeeded: true,
	}, nil
}
