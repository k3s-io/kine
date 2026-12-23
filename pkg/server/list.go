package server

import (
	"context"
	"errors"

	"github.com/sirupsen/logrus"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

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

		// Only the first page of a paginated list needs to count the keys in the range;
		// the count of the keys remaining after each page is carried over to the next.
		// A carried count that does not account for the keys just listed is not used.
		page := pageKey{key: key, end: end, revision: revision}
		if carried, ok := l.pageCounts.get(page); ok && !r.CountOnly && carried > r.Limit {
			count = carried
		} else {
			countRev, count, err = l.backend.Count(ctx, key, end, revision)
			if err != nil {
				return nil, err
			}
		}
		logrus.Tracef("LIST COUNT key=%s, end=%s, revision=%d, currentRev=%d count=%d", key, end, revision, currentRev, count)
		// Only use revision from Count if List was skipped.
		if r.CountOnly {
			currentRev = countRev
		}
		// The next page starts immediately after the last key of this page.
		if more {
			page.key = kvs[len(kvs)-1].Key + "\x00"
			l.pageCounts.put(page, count-int64(len(kvs)))
		}
	}

	return &RangeResponse{
		Header: &etcdserverpb.ResponseHeader{Revision: currentRev},
		Kvs:    kvs,
		More:   more,
		Count:  count,
	}, nil
}
