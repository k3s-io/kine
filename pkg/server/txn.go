package server

import (
	"bytes"
	"context"
	"errors"
	"time"

	"github.com/sirupsen/logrus"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// maxTxnAttempts bounds the retries of a transaction whose key is written
// by others between its steps.
const maxTxnAttempts = 5

// undoTimeout bounds the delete of a key created under a lease that has ended.
const undoTimeout = 2 * time.Second

var errKeyChanged = errors.New("key was written during the transaction")

// singleKeyTxn compares the create or the mod revision of one key and, where
// the comparison holds, writes that key at most once; the rest is reads. The
// lock and election recipes of the etcd client send nothing else.
type singleKeyTxn struct {
	key    string
	target etcdserverpb.Compare_CompareTarget
	// revision 0 asks for a key that is not there.
	revision int64
	// put or del is the write where the comparison holds; both may be nil.
	put              *etcdserverpb.PutRequest
	del              *etcdserverpb.DeleteRangeRequest
	success, failure []*etcdserverpb.RequestOp
}

func parseSingleKeyTxn(txn *etcdserverpb.TxnRequest) (singleKeyTxn, bool) {
	if len(txn.Compare) != 1 {
		return singleKeyTxn{}, false
	}
	t, ok := parseCompare(txn.Compare[0])
	if !ok {
		return singleKeyTxn{}, false
	}
	t.success, t.failure = txn.Success, txn.Failure
	for _, op := range txn.Success {
		if !t.takeSuccess(op) {
			return singleKeyTxn{}, false
		}
	}
	if t.revision == 0 && t.put == nil {
		return singleKeyTxn{}, false
	}
	for _, op := range txn.Failure {
		if !isPlainRead(op.GetRequestRange()) {
			return singleKeyTxn{}, false
		}
	}
	return t, true
}

func parseCompare(c *etcdserverpb.Compare) (singleKeyTxn, bool) {
	t := singleKeyTxn{key: string(c.Key), target: c.Target}
	switch c.Target {
	case etcdserverpb.Compare_CREATE:
		t.revision = c.GetCreateRevision()
	case etcdserverpb.Compare_MOD:
		t.revision = c.GetModRevision()
	default:
		return t, false
	}
	// kine keeps its own compact revision under this key
	if bytes.Equal(c.Key, compactRevKey) {
		return t, false
	}
	return t, c.Result == etcdserverpb.Compare_EQUAL && len(c.Key) != 0 && len(c.RangeEnd) == 0 && t.revision >= 0
}

// takeSuccess accepts a read, or the one write of the compared key.
func (t *singleKeyTxn) takeSuccess(op *etcdserverpb.RequestOp) bool {
	if isPlainRead(op.GetRequestRange()) {
		return true
	}
	if t.put != nil || t.del != nil {
		return false
	}
	if put := op.GetRequestPut(); put != nil {
		t.put = put
		return string(put.Key) == t.key && !put.PrevKv && !put.IgnoreValue && !put.IgnoreLease
	}
	if del := op.GetRequestDeleteRange(); del != nil {
		t.del = del
		return string(del.Key) == t.key && len(del.RangeEnd) == 0 && !del.PrevKv
	}
	return false
}

func isPlainRead(r *etcdserverpb.RangeRequest) bool {
	return r != nil && r.Revision == 0 && checkRangeOptions(r) == nil
}

func (t *singleKeyTxn) holds(kv *KeyValue) bool {
	if kv == nil {
		return false
	}
	if t.target == etcdserverpb.Compare_CREATE {
		return kv.CreateRevision == t.revision
	}
	return kv.ModRevision == t.revision
}

// singleKeyTxn runs the transaction. The comparison and the write are one
// step for the storage: the write names the revision it replaces.
func (l *LimitedServer) singleKeyTxn(ctx context.Context, t singleKeyTxn) (*etcdserverpb.TxnResponse, error) {
	if t.revision == 0 && l.waiter == nil {
		// the answer to a create waits for the order of revisions
		return nil, ErrNotSupported
	}
	if t.put != nil {
		if err := l.checkSessionLease(ctx, t.put.Lease); err != nil {
			return nil, err
		}
	}
	attempt := l.compareTxn
	if t.revision == 0 {
		attempt = l.createTxn
	}
	for range maxTxnAttempts {
		resp, err := attempt(ctx, t)
		if err != errKeyChanged {
			return resp, err
		}
	}
	return nil, status.Errorf(codes.Unavailable, "etcdserver: key was written during each of %d attempts of the transaction", maxTxnAttempts)
}

// checkSessionLease also refuses a legacy lease number: it is a
// time to live, and two sessions under one such number would share their key.
func (l *LimitedServer) checkSessionLease(ctx context.Context, lease int64) error {
	if lease != 0 && IsLegacyLease(lease) {
		return ErrLeaseNotFound
	}
	return l.checkLease(ctx, lease)
}

func (l *LimitedServer) createTxn(ctx context.Context, t singleKeyTxn) (*etcdserverpb.TxnResponse, error) {
	rev, err := l.backend.Create(ctx, t.key, t.put.Value, t.put.Lease)
	if err == nil {
		return l.answerCreate(ctx, t, rev)
	}
	if err != ErrKeyExists {
		return nil, err
	}
	rev, kv, err := l.backend.Get(ctx, t.key, 0, true)
	if err != nil {
		return nil, err
	}
	if kv == nil {
		// deleted since the create: the recipe takes the key from the read of
		// this branch unchecked, so an empty read is not an answer
		return nil, errKeyChanged
	}
	// the client takes its place in the queue from this answer, as from the
	// answer of the create: wait for that revision as well
	if err := l.waiter.WaitSettled(ctx, kv.CreateRevision); err != nil {
		return nil, err
	}
	// the key may be of an earlier acquire under a lease that has ended
	// since, and be deleted right now
	if err := l.checkLease(ctx, t.put.Lease); err != nil {
		return nil, err
	}
	return l.txnResponse(ctx, t, false, rev)
}

// answerCreate answers a create once no row below its revision can still
// appear: the client takes the revision for its place in the queue, and a
// rival that commits late below it would be missing in the read of the answer.
//
// When the answer fails the key stays under its lease, as in etcd when the
// answer of an applied transaction is lost. Only a key written under a lease
// that has ended meanwhile is deleted again.
func (l *LimitedServer) answerCreate(ctx context.Context, t singleKeyTxn, rev int64) (*etcdserverpb.TxnResponse, error) {
	if err := l.waiter.WaitSettled(ctx, rev); err != nil {
		return nil, err
	}
	if err := l.checkLease(ctx, t.put.Lease); err != nil {
		if err == ErrLeaseNotFound {
			l.undoCreate(ctx, t.key, rev)
		}
		return nil, err
	}
	return l.txnResponse(ctx, t, true, rev)
}

// undoCreate deletes the key with a time of its own: the client may be
// gone. A key that is not deleted is left to the lessor.
func (l *LimitedServer) undoCreate(ctx context.Context, key string, rev int64) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), undoTimeout)
	defer cancel()
	if _, _, deleted, err := l.backend.Delete(ctx, key, rev); err != nil || !deleted {
		logrus.Warnf("key %s created at revision %d under a lease that has ended is left to the lessor: deleted=%v, err=%v", key, rev, deleted, err)
	}
}

// compareTxn reads the key, compares it and writes it on the condition
// that it is still at the revision that was read.
func (l *LimitedServer) compareTxn(ctx context.Context, t singleKeyTxn) (*etcdserverpb.TxnResponse, error) {
	rev, kv, err := l.backend.Get(ctx, t.key, 0, true)
	if err != nil {
		return nil, err
	}
	if !t.holds(kv) {
		return l.txnResponse(ctx, t, false, rev)
	}
	written := true
	switch {
	case t.put != nil:
		rev, _, written, err = l.backend.Update(ctx, t.key, t.put.Value, kv.ModRevision, t.put.Lease)
	case t.del != nil:
		rev, _, written, err = l.backend.Delete(ctx, t.key, kv.ModRevision)
	}
	if err != nil {
		return nil, err
	}
	if !written {
		return nil, errKeyChanged
	}
	return l.txnResponse(ctx, t, true, rev)
}

// txnResponse answers the operations of the branch; the reads are made at
// the revision of the write, or the one the key was read at.
func (l *LimitedServer) txnResponse(ctx context.Context, t singleKeyTxn, succeeded bool, rev int64) (*etcdserverpb.TxnResponse, error) {
	header := &etcdserverpb.ResponseHeader{Revision: rev}
	branch := t.failure
	if succeeded {
		branch = t.success
	}
	responses := make([]*etcdserverpb.ResponseOp, len(branch))
	for i, op := range branch {
		switch {
		case op.GetRequestPut() != nil:
			responses[i] = &etcdserverpb.ResponseOp{Response: &etcdserverpb.ResponseOp_ResponsePut{
				ResponsePut: &etcdserverpb.PutResponse{Header: header},
			}}
		case op.GetRequestDeleteRange() != nil:
			responses[i] = &etcdserverpb.ResponseOp{Response: &etcdserverpb.ResponseOp_ResponseDeleteRange{
				ResponseDeleteRange: &etcdserverpb.DeleteRangeResponse{Header: header, Deleted: 1},
			}}
		default:
			read, err := l.readAt(ctx, op.GetRequestRange(), rev)
			if err != nil {
				return nil, err
			}
			responses[i] = &etcdserverpb.ResponseOp{Response: &etcdserverpb.ResponseOp_ResponseRange{ResponseRange: read}}
		}
	}
	return &etcdserverpb.TxnResponse{Header: header, Succeeded: succeeded, Responses: responses}, nil
}

func (l *LimitedServer) readAt(ctx context.Context, r *etcdserverpb.RangeRequest, rev int64) (*etcdserverpb.RangeResponse, error) {
	at := proto.CloneOf(r)
	at.Revision = rev
	resp, err := l.Range(ctx, at)
	if err != nil {
		return nil, err
	}
	return &etcdserverpb.RangeResponse{
		Header: &etcdserverpb.ResponseHeader{Revision: rev},
		Kvs:    toKVs(resp.Kvs...),
		More:   resp.More,
		Count:  resp.Count,
	}, nil
}
