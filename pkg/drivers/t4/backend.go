package t4

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/k3s-io/kine/pkg/broadcaster"
	kserver "github.com/k3s-io/kine/pkg/server"
	"github.com/k3s-io/kine/pkg/ttl"
	"github.com/sirupsen/logrus"
	"github.com/t4db/t4"
)

// backend implements kine's server.Backend using a *t4.Node.
type backend struct {
	node        *t4.Node
	broadcaster broadcaster.Broadcaster
	ctx         context.Context
}

// Start blocks until the t4 node is ready to serve writes, retrying
// with backoff for up to 60 seconds. This guards against kine's health-check
// write firing before a large S3 checkpoint restore has finished.
//
// On first start it also seeds the health key with a Create+Update so the
// initial currentRevision matches what the memory and nats drivers expose
// (rev=2 after bootstrap). The k8s apiserver storage tests assume this
// shape.
func (b *backend) Start(ctx context.Context) error {
	b.ctx = ctx
	const (
		retryInterval = 500 * time.Millisecond
		retryTimeout  = 60 * time.Second
	)
	deadline := time.Now().Add(retryTimeout)
	for {
		_, err := b.node.Create(ctx, kserver.HealthKey, []byte(kserver.HealthVal), 0)
		if err == nil || errors.Is(err, t4.ErrKeyExists) {
			if err = b.refreshHealthKey(ctx); err == nil {
				go ttl.Run(ctx, b)
				return nil
			}
		}
		if errors.Is(err, t4.ErrClosed) {
			return err
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("t4: backend not ready after %s: %w", retryTimeout, err)
		}
		logrus.Warnf("t4: backend not yet ready (%v), retrying...", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(retryInterval):
		}
	}
}

func (b *backend) refreshHealthKey(ctx context.Context) error {
	kv, err := b.node.LinearizableGet(ctx, kserver.HealthKey)
	if err != nil {
		return err
	}
	if kv == nil {
		return errors.New("health key disappeared")
	}
	_, _, _, err = b.node.Update(ctx, kserver.HealthKey, []byte(kserver.HealthVal), kv.Revision, 0)
	return err
}

func (b *backend) CurrentRevision(_ context.Context) (int64, error) {
	return b.node.CurrentRevision(), nil
}

func (b *backend) Get(ctx context.Context, key string, revision int64, keysOnly bool) (int64, *kserver.KeyValue, error) {
	curRev := b.node.CurrentRevision()
	if revision > 0 && revision > curRev {
		return curRev, nil, kserver.ErrFutureRev
	}
	if revision > 0 && revision < b.node.CompactRevision() {
		return curRev, nil, kserver.ErrCompacted
	}

	kv, err := b.node.LinearizableGet(ctx, key, readOpts(revision)...)
	if err != nil {
		return curRev, nil, translateErr(err)
	}
	return curRev, toServerKV(kv, keysOnly), nil
}

// readOpts builds the ReadOption slice for a historical read. revision <= 0
// returns no options (HEAD read).
func readOpts(revision int64) []t4.ReadOption {
	if revision <= 0 {
		return nil
	}
	return []t4.ReadOption{t4.WithRevision(revision)}
}

// translateErr maps t4-internal errors to the kine/etcd sentinel errors that
// apiserver understands and retries appropriately.
func translateErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, t4.ErrNoLeader):
		return kserver.ErrNoLeader
	case errors.Is(err, t4.ErrCompacted):
		return kserver.ErrCompacted
	case errors.Is(err, t4.ErrFutureRevision):
		return kserver.ErrFutureRev
	default:
		return err
	}
}

func (b *backend) Create(ctx context.Context, key string, value []byte, lease int64) (int64, error) {
	rev, err := b.node.Create(ctx, key, value, lease)
	if errors.Is(err, t4.ErrKeyExists) {
		return b.node.CurrentRevision(), kserver.ErrKeyExists
	}
	return rev, translateErr(err)
}

func (b *backend) Delete(ctx context.Context, key string, revision int64) (int64, *kserver.KeyValue, bool, error) {
	newRev, oldKV, deleted, err := b.node.DeleteIfRevision(ctx, key, revision)
	if err != nil {
		return 0, nil, false, translateErr(err)
	}
	return newRev, toServerKV(oldKV, false), deleted, nil
}

func (b *backend) List(ctx context.Context, key, end string, limit, revision int64, keysOnly bool) (int64, []*kserver.KeyValue, error) {
	curRev := b.node.CurrentRevision()
	if revision > 0 && revision > curRev {
		return curRev, nil, kserver.ErrFutureRev
	}
	if revision > 0 && revision < b.node.CompactRevision() {
		return curRev, nil, kserver.ErrCompacted
	}
	prefix, startKey := translateRange(key, end)
	opts := readOpts(revision)
	if startKey != "" {
		opts = append(opts, t4.WithFromKey(startKey))
	}
	if limit > 0 {
		opts = append(opts, t4.WithLimit(limit))
	}
	kvs, err := b.node.LinearizableList(ctx, prefix, opts...)
	if err != nil {
		return curRev, nil, translateErr(err)
	}
	out := make([]*kserver.KeyValue, 0, len(kvs))
	for _, kv := range kvs {
		out = append(out, toServerKV(kv, keysOnly))
	}
	return curRev, out, nil
}

func (b *backend) ListStream(ctx context.Context, key, end string, limit, revision int64, keysOnly bool) kserver.ListResult {
	var (
		kvc  = make(chan *kserver.KeyValue, 1)
		errc = make(chan error, 1)
	)
	errorResult := func(err error) kserver.ListResult {
		if err != nil {
			errc <- err
		}
		close(kvc)
		close(errc)
		return kserver.ListResult{KVc: kvc, Errorc: errc}
	}

	curRev := b.node.CurrentRevision()
	if revision > 0 {
		if revision > curRev {
			return errorResult(kserver.ErrFutureRev)
		}
		if revision < b.node.CompactRevision() {
			return errorResult(kserver.ErrCompacted)
		}
	} else {
		revision = curRev
	}
	prefix, startKey := translateRange(key, end)
	opts := readOpts(revision)
	if startKey != "" {
		opts = append(opts, t4.WithFromKey(startKey))
	}
	if limit > 0 {
		opts = append(opts, t4.WithLimit(limit))
	}

	// stream rows into kv channel
	go func() {
		defer close(kvc)
		defer close(errc)
		kvs, err := b.node.LinearizableList(ctx, prefix, opts...)
		if err != nil {
			errc <- translateErr(err)
			return
		}
		for _, kv := range kvs {
			select {
			case kvc <- toServerKV(kv, keysOnly):
			case <-ctx.Done():
				errc <- ctx.Err()
				return
			}
		}
	}()

	return kserver.ListResult{KVc: kvc, Errorc: errc, CurrentRevision: curRev}
}

func (b *backend) Count(ctx context.Context, key, end string, revision int64) (int64, int64, error) {
	curRev := b.node.CurrentRevision()
	if revision > 0 && revision > curRev {
		return curRev, 0, kserver.ErrFutureRev
	}
	if revision > 0 && revision < b.node.CompactRevision() {
		return curRev, 0, kserver.ErrCompacted
	}
	prefix, startKey := translateRange(key, end)
	opts := readOpts(revision)
	if key != "" {
		opts = append(opts, t4.WithFromKey(startKey))
	}
	count, err := b.node.LinearizableCount(ctx, prefix, opts...)
	if err != nil {
		return curRev, 0, translateErr(err)
	}
	return curRev, count, nil
}

func (b *backend) Update(ctx context.Context, key string, value []byte, revision, lease int64) (int64, *kserver.KeyValue, bool, error) {
	newRev, oldKV, updated, err := b.node.Update(ctx, key, value, revision, lease)
	if err != nil {
		return 0, nil, false, translateErr(err)
	}
	return newRev, toServerKV(oldKV, false), updated, nil
}

func (b *backend) Watch(ctx context.Context, revision int64) kserver.WatchResult {
	// starting watching right away so we don't miss anything
	ctx, cancel := context.WithCancel(ctx)
	readChan := b.broadcaster.Watch(ctx, b.startWatch)

	result := make(chan kserver.EventBatch, 100)
	errc := make(chan error, 1)
	wr := kserver.WatchResult{Eventc: result, Errorc: errc}

	// include the current revision in list
	if revision > 1 {
		revision--
	}

	var batch kserver.EventBatch
	var err error

	if revision == 0 {
		wr.CurrentRevision, err = b.CurrentRevision(ctx)
		batch.CurrentRev = wr.CurrentRevision
	} else {
		batch, err = b.after(ctx, revision)
		wr.CurrentRevision = batch.CurrentRev
	}

	if err != nil {
		if !errors.Is(err, context.Canceled) {
			if err == kserver.ErrCompacted {
				wr.CompactRevision = b.node.CompactRevision()
			} else {
				errc <- kserver.ErrGRPCUnhealthy
			}
		}
		cancel()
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

func (b *backend) startWatch() (chan kserver.EventBatch, error) {
	events := make(chan kserver.EventBatch)
	rev := b.node.CompactRevision()
	if rev == 0 {
		rev++
	}
	// PrevKV is required: toServerEvent classifies an event as Create if
	// ev.PrevKV == nil. Without it, every update is reported as a Create
	// and apiserver's watchCache rejects them as duplicate/out-of-order.
	ch, err := b.node.Watch(b.ctx, "", rev, t4.WithPrevKV())
	if err != nil {
		return nil, translateErr(err)
	}

	go func() {
		defer close(events)
		// Coalesce events that are already buffered into a single slice send.
		// kine's server-side already batches, but per-send overhead matters
		// under churn — and a small batch saves a chan op per event.
		// Soft cap aligned with the upstream t4.Node.Watch buffer; the drain
		// loop only takes immediately available events.
		const maxBatch = 64
		for ev := range ch {
			batch := kserver.EventBatch{CurrentRev: ev.KV.Revision, Events: []*kserver.Event{toServerEvent(&ev)}}
		drain:
			for len(batch.Events) < maxBatch {
				select {
				case ev2, ok := <-ch:
					if !ok {
						break drain
					}
					batch.Events = append(batch.Events, toServerEvent(&ev2))
					batch.CurrentRev = ev2.KV.Revision
				default:
					break drain
				}
			}
			select {
			case events <- batch:
			case <-b.ctx.Done():
				return
			}
		}
	}()
	return events, nil
}

func (b *backend) after(ctx context.Context, revision int64) (kserver.EventBatch, error) {
	// watch is inclusive, so start at the next revision
	revision++
	compactRev := b.node.CompactRevision()
	batch := kserver.EventBatch{CurrentRev: b.node.CurrentRevision()}
	// The compact revision itself can still be queried, so it is only an error to watch anything before compactRev - 1
	if revision > batch.CurrentRev {
		return batch, nil
	} else if revision < compactRev-1 {
		return batch, kserver.ErrCompacted
	}

	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ch, err := b.node.Watch(wctx, "", revision, t4.WithPrevKV())
	if err != nil {
		return batch, translateErr(err)
	}

	for {
		select {
		case ev, ok := <-ch:
			if ok {
				// PrevKV should be nil if key revision is below the compact boundary; ref:
				// https://github.com/kubernetes/kubernetes/blob/v1.37.0/staging/src/k8s.io/apiserver/pkg/storage/etcd3/event.go#L66-L67
				if ev.Revision-1 < compactRev {
					ev.PrevKV = nil
				}
				batch.Events = append(batch.Events, toServerEvent(&ev))
				if ev.KV.Revision >= batch.CurrentRev {
					return batch, nil
				}
			}
		case <-ctx.Done():
			return batch, ctx.Err()
		}
	}
}

func (b *backend) DbSize(_ context.Context) (int64, error) {
	dbDir := filepath.Join(b.node.Config().DataDir, "db")
	var total int64
	err := filepath.Walk(dbDir, func(_ string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return err
		}
		total += info.Size()
		return nil
	})
	return total, err
}

func (b *backend) Compact(ctx context.Context, revision int64) (int64, error) {
	if err := b.node.Compact(ctx, revision); err != nil {
		return 0, translateErr(err)
	}
	return revision, nil
}

// ── helpers ───────────────────────────────────────────────────────────────────

func toServerKV(kv *t4.KeyValue, keysOnly bool) *kserver.KeyValue {
	if kv == nil {
		return nil
	}
	skv := &kserver.KeyValue{
		Key:            kv.Key,
		CreateRevision: kv.CreateRevision,
		ModRevision:    kv.Revision,
		Lease:          kv.Lease,
	}
	if !keysOnly {
		skv.Value = kv.Value
	}
	return skv
}

func toServerEvent(ev *t4.Event) *kserver.Event {
	se := &kserver.Event{
		Delete: ev.Type == t4.EventDelete,
		Create: ev.Type == t4.EventPut && ev.PrevKV == nil,
		KV:     toServerKV(ev.KV, false),
	}
	if ev.PrevKV != nil {
		se.PrevKV = toServerKV(ev.PrevKV, false)
	}
	return se
}

func translateRange(key, end string) (prefix, startKey string) {
	if end != "" && len(key) > len(end) {
		return key[:len(end)], key
	}
	return key, ""
}
