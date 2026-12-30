package server

import (
	"context"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

type LimitedServer struct {
	notifyInterval time.Duration
	backend        Backend
	waiter         RevisionWaiter // nil when the backend does not order its revisions
	lessor         Lessor
	scheme         string
}

// checkLease refuses a write under a lease that is not there. A legacy
// lease number is the time to live of the key itself.
func (l *LimitedServer) checkLease(ctx context.Context, lease int64) error {
	if IsLegacyLease(lease) {
		return nil
	}
	exists, err := l.lessor.Exists(ctx, lease)
	if err != nil {
		return err
	}
	if !exists {
		return ErrLeaseNotFound
	}
	return nil
}

func (l *LimitedServer) Range(ctx context.Context, r *etcdserverpb.RangeRequest) (*RangeResponse, error) {
	if len(r.RangeEnd) == 0 {
		return l.get(ctx, r)
	}
	return l.list(ctx, r)
}

func (l *LimitedServer) Txn(ctx context.Context, txn *etcdserverpb.TxnRequest) (*etcdserverpb.TxnResponse, error) {
	if put := isCreate(txn); put != nil {
		return l.create(ctx, put)
	}
	if rev, keys, prevKV, getOnFailure, ok := isDelete(txn); ok {
		return l.delete(ctx, keys, rev, prevKV, getOnFailure)
	}
	if rev, key, value, lease, getOnFailure, ok := isUpdate(txn); ok {
		return l.update(ctx, rev, key, value, lease, getOnFailure)
	}
	if ver, value, ok := isCompact(txn); ok {
		return l.compact(ctx, ver, value)
	}
	if t, ok := parseSingleKeyTxn(txn); ok {
		return l.singleKeyTxn(ctx, t)
	}
	return nil, ErrNotSupported
}

type ResponseHeader struct {
	Revision int64
}

type RangeResponse struct {
	Header *etcdserverpb.ResponseHeader
	Kvs    []*KeyValue
	More   bool
	Count  int64
}
