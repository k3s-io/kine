package server

import (
	"context"
	"errors"

	"github.com/sirupsen/logrus"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// maxSortedKeys bounds the keys of a sorted or filtered list.
const maxSortedKeys = 10000

func (l *LimitedServer) list(ctx context.Context, r *etcdserverpb.RangeRequest) (*RangeResponse, error) {
	if len(r.RangeEnd) == 0 {
		return nil, errors.New("invalid range end length of 0")
	}

	key := string(r.Key)
	end := string(r.RangeEnd)
	if key == "\x00" && end == "\x00" {
		key = ""
		end = ""
	}

	revision := int64(0)
	if r.Revision > 0 {
		revision = r.Revision
	}

	if !r.CountOnly && (r.SortTarget == etcdserverpb.RangeRequest_CREATE || r.MaxCreateRevision != 0) {
		return l.listSorted(ctx, key, end, revision, r)
	}

	limit := r.Limit
	if limit > 0 {
		limit++
	}

	var currentRev int64
	var kvs []*KeyValue
	var err error
	if !r.CountOnly {
		currentRev, kvs, err = l.backend.List(ctx, key, end, limit, revision, r.KeysOnly)
		logrus.Tracef("LIST key=%s, end=%s, revision=%d, currentRev=%d count=%d, limit=%d, keysOnly=%v", key, end, revision, currentRev, len(kvs), r.Limit, r.KeysOnly)
		if err != nil {
			return nil, err
		}
	}

	var more bool
	var count = int64(len(kvs))
	if r.CountOnly || (limit > 0 && count > r.Limit) {
		if len(kvs) > 1 {
			kvs = kvs[:len(kvs)-1]
			more = true
		}

		// Count at revision from List. If List was skipped then currentRev is 0 and revision is unchanged.
		var countRev int64
		if revision == 0 {
			revision = currentRev
		}

		countRev, count, err = l.backend.Count(ctx, key, end, revision)
		logrus.Tracef("LIST COUNT key=%s, end=%s, revision=%d, currentRev=%d count=%d", key, end, revision, currentRev, count)
		if err != nil {
			return nil, err
		}
		// Only use revision from Count if List was skipped.
		if r.CountOnly {
			currentRev = countRev
		}
	}

	return &RangeResponse{
		Header: &etcdserverpb.ResponseHeader{Revision: currentRev},
		Kvs:    kvs,
		More:   more,
		Count:  count,
	}, nil
}

// listSorted answers a list sorted or filtered by create revision. The backend
// can do neither, so the limit applies only after both.
func (l *LimitedServer) listSorted(ctx context.Context, key, end string, revision int64, r *etcdserverpb.RangeRequest) (*RangeResponse, error) {
	if key == "" && revision != 0 {
		// the SQL backends take it for a read of one key and return nothing
		return nil, unsupported("sorted or filtered range of all keys at a revision")
	}

	settled := int64(0)
	if revision == 0 && key != "" && l.waiter != nil {
		var err error
		if settled, err = l.settledForRead(ctx); err != nil {
			return nil, err
		}
		revision = settled
	}

	currentRev, kvs, err := l.backend.List(ctx, key, end, maxSortedKeys+1, revision, r.KeysOnly)
	logrus.Tracef("LIST SORTED key=%s, end=%s, revision=%d, currentRev=%d count=%d, limit=%d, keysOnly=%v", key, end, revision, currentRev, len(kvs), r.Limit, r.KeysOnly)
	if err != nil {
		return nil, err
	}

	if settled != 0 {
		currentRev = settled
	}

	if len(kvs) > maxSortedKeys {
		return nil, status.Errorf(codes.ResourceExhausted, "etcdserver: more than %d keys in a range sorted or filtered by create revision", maxSortedKeys)
	}

	// the count is that of the whole range, as in etcd
	count := int64(len(kvs))
	kvs = pruneByRevision(kvs, r.MaxCreateRevision)
	if r.SortTarget == etcdserverpb.RangeRequest_CREATE {
		sortKVs(kvs, r.SortOrder)
	}
	more := r.Limit > 0 && int64(len(kvs)) > r.Limit
	if more {
		kvs = kvs[:r.Limit]
	}

	return &RangeResponse{
		Header: &etcdserverpb.ResponseHeader{Revision: currentRev},
		Kvs:    kvs,
		More:   more,
		Count:  count,
	}, nil
}

// settledForRead returns the revision the queue of a mutex or an election is
// read at. The session opens its watch from the revision of the answer: above
// a row that is still to commit, it would never get the delete it waits for.
// The highest revision is asked from the storage, as the client may have
// written its key through another server.
func (l *LimitedServer) settledForRead(ctx context.Context) (int64, error) {
	stored, err := l.waiter.StoredRevision(ctx)
	if err != nil {
		return 0, err
	}
	if err := l.waiter.WaitSettled(ctx, stored); err != nil {
		return 0, err
	}
	return l.waiter.SettledRevision(ctx)
}
