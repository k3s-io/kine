package server

import (
	"context"

	"github.com/sirupsen/logrus"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

func isCreate(txn *etcdserverpb.TxnRequest) *etcdserverpb.PutRequest {
	if len(txn.Compare) == 1 &&
		txn.Compare[0].Target == etcdserverpb.Compare_MOD &&
		txn.Compare[0].Result == etcdserverpb.Compare_EQUAL &&
		txn.Compare[0].GetModRevision() == 0 &&
		len(txn.Failure) == 0 &&
		len(txn.Success) == 1 &&
		txn.Success[0].GetRequestPut() != nil {
		return txn.Success[0].GetRequestPut()
	}
	return nil
}

func (l *LimitedServer) create(ctx context.Context, put *etcdserverpb.PutRequest) (*etcdserverpb.TxnResponse, error) {
	if put.IgnoreLease {
		return nil, unsupported("ignoreLease")
	} else if put.IgnoreValue {
		return nil, unsupported("ignoreValue")
	} else if put.PrevKv {
		return nil, unsupported("prevKv")
	}
	if err := l.checkLease(ctx, put.Lease); err != nil {
		return nil, err
	}

	rev, err := l.backend.Create(ctx, string(put.Key), put.Value, put.Lease)
	if logrus.IsLevelEnabled(logrus.TraceLevel) {
		logrus.Tracef("CREATE key=%s, currentRev=%d", put.Key, rev)
	}

	if err == ErrKeyExists {
		return &etcdserverpb.TxnResponse{
			Header:    &etcdserverpb.ResponseHeader{Revision: rev},
			Succeeded: false,
		}, nil
	} else if err != nil {
		return nil, err
	}

	return &etcdserverpb.TxnResponse{
		Header: &etcdserverpb.ResponseHeader{Revision: rev},
		Responses: []*etcdserverpb.ResponseOp{
			{
				Response: &etcdserverpb.ResponseOp_ResponsePut{
					ResponsePut: &etcdserverpb.PutResponse{
						Header: &etcdserverpb.ResponseHeader{Revision: rev},
					},
				},
			},
		},
		Succeeded: true,
	}, nil
}
