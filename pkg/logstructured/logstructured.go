package logstructured

import (
	"context"
	"errors"

	"github.com/sirupsen/logrus"

	"github.com/k3s-io/kine/pkg/server"
	"github.com/k3s-io/kine/pkg/ttl"
)

type Log interface {
	Start(ctx context.Context) error
	CompactRevision(ctx context.Context) (int64, error)
	CurrentRevision(ctx context.Context) (int64, error)
	List(ctx context.Context, key, end string, limit, revision int64, includeDeletes, keysOnly bool) (server.EventBatch, error)
	ListStream(ctx context.Context, key, end string, limit, revision int64, includeDeletes, keysOnly bool) server.ListResult
	Count(ctx context.Context, key, end string, revision int64) (int64, int64, error)
	After(ctx context.Context, key, end string, revision, limit int64) (server.EventBatch, error)
	Watch(ctx context.Context) <-chan server.EventBatch
	Append(ctx context.Context, event *server.Event) (int64, error)
	DbSize(ctx context.Context) (int64, error)
	Compact(ctx context.Context, revision int64) (int64, error)
}

type LogStructured struct {
	log Log
}

func New(log Log) *LogStructured {
	return &LogStructured{
		log: log,
	}
}

func (l *LogStructured) Start(ctx context.Context) error {
	if err := l.log.Start(ctx); err != nil {
		return err
	}
	// See https://github.com/kubernetes/kubernetes/blob/442a69c3bdf6fe8e525b05887e57d89db1e2f3a5/staging/src/k8s.io/apiserver/pkg/storage/storagebackend/factory/etcd3.go#L97
	if _, err := l.Create(ctx, server.HealthKey, []byte(server.HealthVal), 0); err != nil && err != server.ErrKeyExists {
		logrus.Errorf("Failed to create health check key: %v", err)
	}
	go ttl.Run(ctx, l)
	return nil
}

func (l *LogStructured) Get(ctx context.Context, key string, revision int64, keysOnly bool) (revRet int64, kvRet *server.KeyValue, errRet error) {
	defer func() {
		l.adjustRevision(ctx, &revRet)
		logrus.Tracef("GET %s, rev=%d => rev=%d, kv=%v, err=%v", key, revision, revRet, kvRet != nil, errRet)
	}()

	rev, event, err := l.get(ctx, key, revision, false, keysOnly)
	if event == nil {
		return rev, nil, err
	}
	return rev, event.KV, err
}

func (l *LogStructured) get(ctx context.Context, key string, revision int64, includeDeletes, keysOnly bool) (int64, *server.Event, error) {
	batch, err := l.log.List(ctx, key, "", 1, revision, includeDeletes, keysOnly)
	if err != nil {
		return batch.CurrentRev, nil, err
	}
	if len(batch.Events) == 0 {
		return batch.CurrentRev, nil, nil
	}
	return batch.CurrentRev, batch.Events[0], nil
}

func (l *LogStructured) adjustRevision(ctx context.Context, rev *int64) {
	if *rev != 0 {
		return
	}

	if newRev, err := l.log.CurrentRevision(ctx); err == nil {
		*rev = newRev
	}
}

func (l *LogStructured) Create(ctx context.Context, key string, value []byte, lease int64) (revRet int64, errRet error) {
	defer func() {
		l.adjustRevision(ctx, &revRet)
		logrus.Tracef("CREATE %s, size=%d, lease=%d => rev=%d, err=%v", key, len(value), lease, revRet, errRet)
	}()

	createEvent := &server.Event{
		Create: true,
		KV: &server.KeyValue{
			Key:   key,
			Value: value,
			Lease: lease,
		},
		PrevKV: &server.KeyValue{},
	}

	rev, err := l.log.Append(ctx, createEvent)
	if err != nil {
		return 0, server.NewErrSQLInsertFailed(err)
	}
	if rev == 0 {
		readRev, event, err := l.get(ctx, key, 0, true, true)
		if err != nil {
			return 0, err
		}
		if event == nil {
			return 0, server.NewErrSQLInsertFailed(errors.New("create wrote no row and key is absent"))
		}
		if !event.Delete {
			// Return the database's current revision from this read. Returning 0 would
			// let adjustRevision substitute the cached current revision, which can
			// trail rows from other kine servers. Callers read the existing key at
			// the revision we return.
			return readRev, server.ErrKeyExists
		}
		createEvent.PrevKV.ModRevision = event.KV.ModRevision
		rev, err = l.log.Append(ctx, createEvent)
		if err != nil {
			return 0, server.NewErrSQLInsertFailed(err)
		}
		if rev == 0 {
			// The recreate lost to another writer, so read the database's current
			// revision again.
			readRev, _, err := l.get(ctx, key, 0, true, true)
			if err != nil {
				return 0, err
			}
			return readRev, server.ErrKeyExists
		}
	}
	return rev, nil
}

func (l *LogStructured) Delete(ctx context.Context, key string, revision int64) (revRet int64, kvRet *server.KeyValue, deletedRet bool, errRet error) {
	defer func() {
		l.adjustRevision(ctx, &revRet)
		logrus.Tracef("DELETE %s, rev=%d => rev=%d, kv=%v, deleted=%v, err=%v", key, revision, revRet, kvRet != nil, deletedRet, errRet)
	}()

	deleteEvent := &server.Event{
		Delete: true,
		KV:     &server.KeyValue{Key: key},
		PrevKV: &server.KeyValue{ModRevision: revision},
	}

	rev, err := l.log.Append(ctx, deleteEvent)
	if err != nil {
		return 0, nil, false, server.NewErrSQLInsertFailed(err)
	}
	if rev == 0 {
		rev, event, err := l.get(ctx, key, 0, true, false)
		if err != nil {
			return 0, nil, false, err
		}
		if event == nil {
			return rev, nil, true, nil
		}
		if event.Delete {
			return rev, nil, false, nil
		}
		return rev, event.KV, false, nil
	}

	deleteEvent.KV.ModRevision = rev
	return rev, deleteEvent.KV, true, nil
}

func (l *LogStructured) List(ctx context.Context, key, end string, limit, revision int64, keysOnly bool) (revRet int64, kvRet []*server.KeyValue, errRet error) {
	defer func() {
		logrus.Tracef("LIST %s, end=%s, limit=%d, rev=%d => rev=%d, kvs=%d, err=%v", key, end, limit, revision, revRet, len(kvRet), errRet)
	}()

	batch, err := l.log.List(ctx, key, end, limit, revision, false, keysOnly)
	kvs := make([]*server.KeyValue, 0, len(batch.Events))
	for _, event := range batch.Events {
		kvs = append(kvs, event.KV)
	}
	return batch.CurrentRev, kvs, err
}

func (l *LogStructured) ListStream(ctx context.Context, key, end string, limit, revision int64, keysOnly bool) server.ListResult {
	return l.log.ListStream(ctx, key, end, limit, revision, false, keysOnly)
}

func (l *LogStructured) Count(ctx context.Context, key, end string, revision int64) (revRet int64, count int64, err error) {
	defer func() {
		logrus.Tracef("COUNT %s, end=%s, rev=%d => rev=%d, count=%d, err=%v", key, end, revision, revRet, count, err)
	}()
	return l.log.Count(ctx, key, end, revision)
}

func (l *LogStructured) Update(ctx context.Context, key string, value []byte, revision, lease int64) (revRet int64, kvRet *server.KeyValue, updateRet bool, errRet error) {
	defer func() {
		l.adjustRevision(ctx, &revRet)
		kvRev := int64(0)
		if kvRet != nil {
			kvRev = kvRet.ModRevision
		}
		if logrus.IsLevelEnabled(logrus.TraceLevel) {
			logrus.Tracef("UPDATE %s, value=%d, rev=%d, lease=%v => rev=%d, kvrev=%d, updated=%v, err=%v", key, len(value), revision, lease, revRet, kvRev, updateRet, errRet)
		}
	}()

	updateEvent := &server.Event{
		KV: &server.KeyValue{
			Key:   key,
			Value: value,
			Lease: lease,
		},
		PrevKV: &server.KeyValue{ModRevision: revision},
	}

	rev, err := l.log.Append(ctx, updateEvent)
	if err != nil {
		return 0, nil, false, server.NewErrSQLInsertFailed(err)
	}
	if rev == 0 {
		rev, event, err := l.get(ctx, key, 0, false, false)
		if event == nil || err != nil {
			return rev, nil, false, err
		}
		return rev, event.KV, false, nil
	}

	updateEvent.KV.ModRevision = rev
	return rev, updateEvent.KV, true, nil
}

func (l *LogStructured) Watch(ctx context.Context, revision int64) server.WatchResult {
	// starting watching right away so we don't miss anything
	ctx, cancel := context.WithCancel(ctx)
	readChan := l.log.Watch(ctx)

	result := make(chan server.EventBatch, 100)
	errc := make(chan error, 1)
	wr := server.WatchResult{Eventc: result, Errorc: errc}

	// include the current revision in list
	if revision > 1 {
		revision--
	}

	var batch server.EventBatch
	var err error

	if revision == 0 {
		wr.CurrentRevision, err = l.CurrentRevision(ctx)
		batch.CurrentRev = wr.CurrentRevision
	} else {
		batch, err = l.log.After(ctx, "", "", revision, 0)
		wr.CurrentRevision = batch.CurrentRev
	}

	if err != nil {
		if !errors.Is(err, context.Canceled) {
			if err == server.ErrCompacted {
				compact, _ := l.log.CompactRevision(ctx)
				if compact == revision+1 {
					// ignore ErrCompact if it was caused by decrementing the revision above
					err = nil
				} else {
					wr.CompactRevision = compact
				}
			} else {
				errc <- err
			}
		}
		if err != nil {
			cancel()
		}
	}

	result <- batch

	rev := wr.CurrentRevision
	go func() {
		defer cancel()
		defer close(result)
		// always ensure we fully read the channel
		for i := range readChan {
			select {
			case result <- i.After(rev):
			case <-ctx.Done():
				// the consumer may have stopped reading; don't block forever on a full channel
				return
			}
		}
	}()

	return wr
}

func (l *LogStructured) DbSize(ctx context.Context) (int64, error) {
	return l.log.DbSize(ctx)
}

func (l *LogStructured) CurrentRevision(ctx context.Context) (int64, error) {
	return l.log.CurrentRevision(ctx)
}

func (l *LogStructured) Compact(ctx context.Context, revision int64) (int64, error) {
	return l.log.Compact(ctx, revision)
}
