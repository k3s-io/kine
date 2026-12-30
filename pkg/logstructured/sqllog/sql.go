package sqllog

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Rican7/retry/backoff"
	"github.com/Rican7/retry/strategy"
	"github.com/k3s-io/kine/pkg/broadcaster"
	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/metrics"
	"github.com/k3s-io/kine/pkg/query"
	"github.com/k3s-io/kine/pkg/server"
	"github.com/sirupsen/logrus"
)

const minCompactBatchSize = 100

// fillTimeout bounds one attempt to fill a missing revision; the poll loop
// reads the log again and retries.
const fillTimeout = 2 * time.Second

// gapWarnAfter is how long the poll loop stands on a missing revision before
// the log says so, gapWarnInterval how often it says so again.
const (
	gapWarnAfter    = 10 * time.Second
	gapWarnInterval = time.Minute
)

type SQLLog struct {
	sync.RWMutex

	d                     server.Dialect
	wg                    *sync.WaitGroup
	broadcaster           broadcaster.Broadcaster
	ctx                   context.Context
	notify                chan int64
	currentRev            atomic.Int64
	settled               settledRevision
	compactInterval       time.Duration
	compactIntervalJitter int
	compactTimeout        time.Duration
	compactIsolation      sql.IsolationLevel
	compactMinRetain      int64
	compactBatchSize      int64
	disableHealthKey      bool
	pollInterval          time.Duration
	pollBatchSize         int64
}

func New(d server.Dialect, wg *sync.WaitGroup, cfg *drivers.Config) *SQLLog {
	return &SQLLog{
		d:                     d,
		wg:                    wg,
		notify:                make(chan int64, 1024),
		compactInterval:       cfg.CompactInterval,
		compactIntervalJitter: cfg.CompactIntervalJitter,
		compactTimeout:        cfg.CompactTimeout,
		compactIsolation:      cmp.Or(cfg.CompactIsolation, sql.LevelSerializable),
		compactMinRetain:      cfg.CompactMinRetain,
		compactBatchSize:      cfg.CompactBatchSize,
		disableHealthKey:      cfg.DisableHealthKey,
		pollInterval:          cfg.PollInterval,
		pollBatchSize:         cfg.PollBatchSize,
	}
}

func (s *SQLLog) Start(ctx context.Context) error {
	if s.compactBatchSize < minCompactBatchSize {
		return fmt.Errorf("compact-batch-size %d too small: must be at least %d", s.compactBatchSize, minCompactBatchSize)
	}

	s.ctx = ctx
	if err := s.compactStart(s.ctx); err != nil {
		return err
	}
	// The poll loop starts with the log and not with the first watch: the
	// settled revision is asked for by requests that open no watch.
	return s.broadcaster.Start(s.startWatch)
}

func (s *SQLLog) HealthKey() bool {
	return !s.disableHealthKey
}

func (s *SQLLog) compactStart(ctx context.Context) error {
	logrus.Tracef("COMPACTSTART")

	rows, err := s.d.After(ctx, "compact_rev_key", "", 0, 0)
	if err != nil {
		return err
	}

	batch, _, err := RowsToEvents(rows, true, true)
	if err != nil {
		return err
	}

	logrus.Tracef("COMPACTSTART len(events)=%v", len(batch.Events))

	if len(batch.Events) == 0 {
		_, err := s.Append(ctx, &server.Event{
			Create: true,
			KV: &server.KeyValue{
				Key:   "compact_rev_key",
				Value: []byte(""),
			},
		})
		return err
	} else if len(batch.Events) == 1 {
		return nil
	}

	t, err := s.d.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return err
	}
	defer t.MustRollback()

	// this is to work around a bug in which we ended up with two compact_rev_key rows
	maxRev := int64(0)
	maxID := int64(0)
	for _, event := range batch.Events {
		if event.PrevKV != nil && event.PrevKV.ModRevision > maxRev {
			maxRev = event.PrevKV.ModRevision
			maxID = event.KV.ModRevision
		}
		logrus.Tracef("COMPACTSTART maxRev=%v maxID=%v", maxRev, maxID)
	}

	for _, event := range batch.Events {
		logrus.Tracef("COMPACTSTART event.KV.ModRevision=%v maxID=%v", event.KV.ModRevision, maxID)
		if event.KV.ModRevision == maxID {
			continue
		}
		if err := t.DeleteRevision(ctx, event.KV.ModRevision); err != nil {
			return err
		}
	}

	return t.Commit()
}

// compactor periodically compacts historical versions of keys.
// It will compact keys with versions older than given interval, but never within the last 1000 revisions.
// In other words, after compaction, it will only contain key revisions set during last interval.
// Any API call for the older versions of keys will return error.
// Interval is the time interval between each compaction. The first compaction happens after "interval".
// This logic is directly cribbed from k8s.io/apiserver/pkg/storage/etcd3/compact.go
func (s *SQLLog) compactor(interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	compactRev, _ := s.CompactRevision(s.ctx)
	targetCompactRev, _ := s.CurrentRevision(s.ctx, true)

	for {
		select {
		case <-s.ctx.Done():
			return
		case <-t.C:
		}
		compactRev, targetCompactRev = s.compactIter(compactRev, targetCompactRev)
	}
}

func (s *SQLLog) compactIter(compactRev, targetCompactRev int64) (int64, int64) {
	logrus.Tracef("COMPACT running compactRev=%d targetCompactRev=%d", compactRev, targetCompactRev)
	// Break up the compaction into smaller batches to avoid locking the database with excessively
	// long transactions. When things are working normally deletes should proceed quite quickly, but if
	// run against a database where compaction has stalled (see rancher/k3s#1311) it may take a long time
	// (several hundred ms) just for the database to execute the subquery to select the revisions to delete.

	var (
		resultLabel    string
		iterCompactRev int64
		iterStart      time.Time
		iterCount      int64
		compactedRev   int64
		currentRev     int64
		err            error
	)

	resultLabel = metrics.ResultSuccess
	iterCompactRev = compactRev
	compactedRev = compactRev
	iterStart = time.Now()
	iterCount = 0

	for iterCompactRev < targetCompactRev {
		// Set move iteration target compactBatchSize revisions forward, or
		// just as far as we need to hit the compaction target if that would
		// overshoot it.
		iterCompactRev += s.compactBatchSize
		if iterCompactRev > targetCompactRev {
			iterCompactRev = targetCompactRev
		}

		// only update the compacted and current revisions if they are valid,
		// but break out of the loop on any error.
		compacted, current, cerr := s.compactRetry(compactedRev, iterCompactRev)
		if compacted != 0 && current != 0 {
			compactedRev = compacted
			currentRev = current
		}
		if cerr != nil {
			err = cerr
			break
		}
		iterCount++
	}

	if iterCount > 0 {
		logrus.Infof("COMPACT compacted from %d to %d in %d transactions over %s", compactRev, compactedRev, iterCount, time.Since(iterStart).Round(time.Millisecond))

		// post-compact operation errors are not critical, but should be reported
		if perr := s.postCompact(); perr != nil {
			logrus.Errorf("Post-compact operations failed: %v", perr)
		}
	}

	// Only store the final results for this compact interval if currentRev is
	// updated to the current compact revision.
	//
	// Note that one or more of the small-batch compact transactions may have
	// succeeded and moved the compact revision forward, even if err is non-nil.
	if currentRev > 0 {
		compactRev = compactedRev
		targetCompactRev = currentRev
	}

	// ErrCompacted indicates that no further work is necessary - either compactRev changed since the
	// last iteration because another client has compacted, or the requested revision has already been compacted.
	if err != nil && err != server.ErrCompacted {
		logrus.Errorf("Compact failed: %v", err)
		resultLabel = metrics.ResultError
	}
	metrics.CompactTotal.WithLabelValues(resultLabel).Inc()

	return compactRev, targetCompactRev
}

// compactRetry calls compact, and starts over with a new transaction if the dialect reports the error as retriable.
// Retrying a failed statement within the same transaction cannot help, as the transaction's read view is unchanged.
func (s *SQLLog) compactRetry(compactRev int64, targetCompactRev int64) (compacted int64, current int64, err error) {
	wait := strategy.Backoff(backoff.Linear(100 * time.Millisecond))
	for retries := uint(0); retries < 20; retries++ {
		compacted, current, err = s.compact(compactRev, targetCompactRev)
		if err != nil && s.d.IsTxRetry(err) {
			logrus.Debugf("COMPACT retriable transaction error (try=%d): %v", retries, err)
			wait(retries)
			continue
		}
		return compacted, current, err
	}
	return compacted, current, err
}

// compact removes deleted or replaced rows from the database, and updates the compact rev key.
// compactRev is the current compact revision; targetCompactRev is the revision to compact to.
// If compactRev does not match what's in the database, we know that someone else has compacted and we don't need to do it.
// Deletion of rows and update of the compact rev key is done within a single transaction. The transaction is rolled back on any error.
//
// On success, the function returns the revision compacted to, and the revision that we should try to compact to next time (the current revision).
// ErrCompacted is returned if the current revision is stale, or the target revision has already been compacted.
// In this case the compact and current revisions from the database are returned.
// On any other error, the returned compact and current revisions should not be used.
//
// This logic is cribbed from k8s.io/apiserver/pkg/storage/etcd3/compact.go
func (s *SQLLog) compact(compactRev int64, targetCompactRev int64) (int64, int64, error) {
	ctx, cancel := context.WithTimeout(s.ctx, s.compactTimeout)
	defer cancel()

	t, err := s.d.BeginTx(ctx, &sql.TxOptions{Isolation: s.compactIsolation})
	if err != nil {
		return 0, 0, fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer t.MustRollback()

	currentRev, err := t.CurrentRevision(ctx)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to get current revision: %w", err)
	}

	dbCompactRev, err := t.GetCompactRevision(ctx)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to get compact revision: %w", err)
	}

	// Check to see if another node already compacted. This is normal on a multi-server cluster.
	if compactRev != dbCompactRev {
		logrus.Infof("COMPACT compact revision changed since last iteration: %d => %d", compactRev, dbCompactRev)
		return dbCompactRev, currentRev, server.ErrCompacted
	}

	// Ensure that we never compact the most recent 1000 revisions
	targetCompactRev = safeCompactRev(targetCompactRev, currentRev, s.compactMinRetain)

	// Never compact above the revision the poll loop has reached: a revision
	// at or below the compact revision is not a gap to it, and it would pass
	// a gap it stands on without its row.
	targetCompactRev = s.settled.below(targetCompactRev)

	// Don't bother compacting to a revision that has already been compacted
	if targetCompactRev <= compactRev {
		logrus.Tracef("COMPACT revision %d has already been compacted", targetCompactRev)
		return dbCompactRev, currentRev, server.ErrCompacted
	}

	logrus.Infof("COMPACT compactRev=%d targetCompactRev=%d currentRev=%d", compactRev, targetCompactRev, currentRev)

	start := time.Now()

	// Set compact revision before compacting - if the compact transaction times
	// out this will get rolled back. Otherwise it is possible for Compact to
	// succeed within the time limit, but SetCompactRevision occurs too late, and
	// the work is wasted.
	if err := t.SetCompactRevision(ctx, targetCompactRev); err != nil {
		return 0, 0, fmt.Errorf("failed to record compact revision: %w", err)
	}

	// compact revisions from old compact revision to new target
	deletedRows, err := t.Compact(ctx, compactRev, targetCompactRev)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to compact to revision %d: %w", targetCompactRev, err)
	}

	// Commit the transaction if we make it all the way through deleting without any
	// errors. The deferred rollback becomes a no-op if the transaction is committed.
	t.MustCommit()
	logrus.Infof("COMPACT deleted %d rows from %d revisions in %s - compacted to %d/%d", deletedRows, (targetCompactRev - compactRev), time.Since(start), targetCompactRev, currentRev)

	return targetCompactRev, currentRev, nil
}

// postCompact executes any driver-specific cleanup after a successful compaction pass.
// The actual operation depends on the Dialect implementation; for example, the SQLite driver
// uses this to run a WAL checkpoint (PRAGMA wal_checkpoint) to flush committed pages back
// into the main database file (this does NOT reclaim free pages or shrink the database file;
// disk space reclamation is handled separately via VACUUM at startup).
func (s *SQLLog) postCompact() error {
	return s.d.PostCompact(s.ctx)
}

func (s *SQLLog) CurrentRevision(ctx context.Context, cached bool) (int64, error) {
	if cached {
		rev := s.currentRev.Load()
		if rev != 0 {
			return rev, nil
		}
	}
	rev, err := s.d.CurrentRevision(ctx)
	if err != nil {
		return 0, err
	}
	s.notifyRevision(rev)

	return rev, nil
}

func (s *SQLLog) CompactRevision(ctx context.Context) (int64, error) {
	return s.d.GetCompactRevision(ctx)
}

func (s *SQLLog) After(ctx context.Context, key, end string, revision, limit int64) (server.EventBatch, error) {
	var (
		batch   server.EventBatch
		compact int64
	)
	rows, err := s.d.After(ctx, key, end, revision, limit)
	if err != nil {
		return batch, err
	}

	batch, compact, err = RowsToEvents(rows, true, true)
	if err != nil {
		return batch, err
	}

	err = s.checkRevision(ctx, revision, compact, batch.CurrentRev)
	if err != nil {
		return batch, err
	}

	return batch, nil
}

func (s *SQLLog) List(ctx context.Context, key, end string, limit, revision int64, includeDeleted, keysOnly bool) (server.EventBatch, error) {
	var (
		err     error
		rows    *sql.Rows
		batch   server.EventBatch
		compact int64
	)
	key = s.d.TranslateStartKey(key)

	if revision == 0 {
		rows, err = s.d.ListCurrent(ctx, key, end, limit, includeDeleted, keysOnly)
	} else {
		rows, err = s.d.List(ctx, key, end, limit, revision, includeDeleted, keysOnly)
	}
	if err != nil {
		return batch, err
	}

	batch, compact, err = RowsToEvents(rows, !keysOnly, false)
	if err != nil {
		return batch, err
	}

	err = s.checkRevision(ctx, revision, compact, batch.CurrentRev)
	if err != nil {
		return batch, err
	}

	// notify the polling loop of the potential new revision.
	s.notifyRevision(batch.CurrentRev)

	return batch, nil
}

func (s *SQLLog) ListStream(ctx context.Context, key, end string, limit, revision int64, includeDeleted, keysOnly bool) server.ListResult {
	var (
		err  error
		rows *sql.Rows
		kvc  = make(chan *server.KeyValue, 1)
		errc = make(chan error, 1)
	)
	errorResult := func(err error) server.ListResult {
		if err != nil {
			errc <- err
		}
		if rows != nil {
			rows.Close()
		}
		close(kvc)
		close(errc)
		return server.ListResult{KVc: kvc, Errorc: errc}
	}

	key = s.d.TranslateStartKey(key)

	if revision == 0 {
		rows, err = s.d.ListCurrent(ctx, key, end, limit, includeDeleted, keysOnly)
	} else {
		rows, err = s.d.List(ctx, key, end, limit, revision, includeDeleted, keysOnly)
	}
	if err != nil {
		return errorResult(err)
	}

	// scan first row now, to get current and compact revs
	var current, compact int64
	if rows.Next() {
		event, err := scan(rows, &current, &compact, !keysOnly, false)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return errorResult(err)
		}
		if event != nil {
			kvc <- event.KV
		}
	}

	err = s.checkRevision(ctx, revision, compact, current)
	if err != nil {
		return errorResult(err)
	}

	// stream rows into kv channel
	go func() {
		defer rows.Close()
		defer close(kvc)
		defer close(errc)
		for rows.Next() {
			event, err := scan(rows, &current, &compact, !keysOnly, false)
			if err != nil {
				errc <- err
				return
			}
			select {
			case kvc <- event.KV:
			case <-ctx.Done():
				errc <- ctx.Err()
				return
			}
		}
		// Next returns false for a read that ended early exactly as it does for
		// the last row, so without this a list cut short by a cancelled query or
		// a dropped connection reaches the client as a complete one.
		if err := rows.Err(); err != nil {
			errc <- err
		}
	}()

	// notify the polling loop of the potential new revision.
	s.notifyRevision(current)

	return server.ListResult{KVc: kvc, Errorc: errc, CurrentRevision: current}
}

// rowsToEvents converts database rows to KV store events.
// if val is false, rows must not include the current value
// if prev is false, rows must additionally not include the previous value
func RowsToEvents(rows *sql.Rows, val, prev bool) (server.EventBatch, int64, error) {
	var (
		batch   server.EventBatch
		compact int64
	)
	defer rows.Close()

	for rows.Next() {
		event, err := scan(rows, &batch.CurrentRev, &compact, val, prev)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return batch, 0, err
		}

		if event != nil {
			batch.Events = append(batch.Events, event)
		}
	}
	// A read that ended on an error is not the whole answer.
	if err := rows.Err(); err != nil {
		return batch, 0, err
	}
	return batch, compact, nil
}

func (s *SQLLog) Watch(ctx context.Context) <-chan server.EventBatch {
	return s.broadcaster.Watch(ctx, s.startWatch)
}

func (s *SQLLog) startWatch() (chan server.EventBatch, error) {
	pollStart, err := s.d.CurrentRevision(s.ctx)
	if err != nil {
		return nil, err
	}

	if s.pollInterval <= 0 {
		return nil, errors.New("datastore poll interval must be greater than zero")
	}

	if s.compactIntervalJitter < 0 || s.compactIntervalJitter > 100 {
		return nil, errors.New("compact interval jitter must be between 0 and 100")
	}

	maxJitter := float64(s.compactIntervalJitter) / 100.0 * float64(s.compactInterval)
	jitter := time.Duration(rand.Float64()*2*maxJitter - maxJitter)

	// The poll loop starts at the compact revision, not at the current one: an
	// insert that is open right now with a lower revision would never be seen
	// as a gap. Nothing is sent to watchers until it has passed the current revision.
	compactRev, err := s.d.GetCompactRevision(s.ctx)
	if err != nil {
		return nil, err
	}

	// start compaction and polling at the same time to watch starts
	// at the oldest revision, but compaction doesn't create gaps
	if s.compactInterval <= 0 {
		logrus.Debugf("COMPACT disabled; automatic compaction will not occur")
	} else {
		go s.compactor(s.compactInterval + jitter)
	}

	// poll() raises currentRev only for rows after pollStart, so raise it to
	// pollStart here. Otherwise CurrentRevision stays behind rows that other
	// kine servers wrote before the watch started, until the poll loop reads a
	// newer row.
	s.advanceCurrentRev(pollStart)
	s.settled.advance(compactRev, compactRev >= pollStart)

	c := make(chan server.EventBatch)
	s.wg.Add(1)
	go s.poll(c, compactRev, pollStart)
	return c, nil
}

// pollPosition is where the poll loop stands in the log.
type pollPosition struct {
	// revision is the last one passed: every revision up to it has been seen.
	revision int64
	// skip is the missing revision the loop has met once and not filled yet.
	skip int64
	// skipSince is when the loop met skip, skipWarned when the log last said so.
	skipSince  time.Time
	skipWarned time.Time
	// passEnd is the revision that was current when the loop started.
	passEnd int64
	// passStart and started are where and when the loop started; passed is
	// set once it has got to passEnd.
	passStart int64
	started   time.Time
	passed    bool
}

// poll reads the log after pollStart and sends its events in the order of
// revisions. Events up to passEnd were there before any watch and are not sent.
func (s *SQLLog) poll(result chan server.EventBatch, pollStart, passEnd int64) {
	var (
		stmt        *query.Stmt
		waitForMore = true
		pos         = pollPosition{revision: pollStart, passEnd: passEnd, passStart: pollStart, started: time.Now()}
		wait        = time.NewTicker(s.pollInterval)
	)

	defer func() {
		wait.Stop()
		s.settled.stop()
		close(result)
		if stmt != nil {
			stmt.Close()
		}
		s.wg.Done()
		logrus.Trace("POLL STOP")
	}()

	logrus.Tracef("POLL START interval=%s", s.pollInterval)
	s.settle(&pos)
	for {
		if waitForMore {
			select {
			case <-s.ctx.Done():
				return
			case check := <-s.notify:
				if check <= pos.revision {
					continue
				}
			case <-wait.C:
			}
		}
		// The wait above is skipped after a full batch.
		if s.ctx.Err() != nil {
			return
		}

		if stmt == nil {
			var err error
			stmt, err = s.d.PrepareAfter(s.ctx, s.pollBatchSize)
			if err != nil {
				logrus.Errorf("Failed to prepare to list latest changes: %v", err)
				waitForMore = true
			}
			continue
		}

		rows, err := s.d.QueryAfter(s.ctx, stmt, pos.revision)
		if err != nil {
			if !errors.Is(err, context.Canceled) {
				logrus.Errorf("Failed to list latest changes: %v", err)
			}
			if stmt != nil {
				stmt.Close()
				stmt = nil
			}
			waitForMore = true
			continue
		}

		batch, compact, err := RowsToEvents(rows, true, true)
		waitForMore = int64(len(batch.Events)) < s.pollBatchSize
		if err != nil {
			logrus.Errorf("Failed to convert rows to events: %v", err)
			waitForMore = true
			continue
		}

		if logrus.IsLevelEnabled(logrus.TraceLevel) {
			logrus.Tracef("POLL AFTER %d, limit=%d, events=%d", pos.revision, s.pollBatchSize, len(batch.Events))
		}

		if len(batch.Events) == 0 {
			if pos.revision < passEnd {
				s.passCompacted(&pos)
			}
			continue
		}

		before := pos.revision
		sequential, fillFailed := s.inOrder(&pos, batch.Events, compact)
		if fillFailed {
			// Nothing has changed: do not read the log again at once.
			waitForMore = true
		}

		// The position is saved only together with the write to the channel: saved
		// earlier, a failure in between would leave revisions reported and not sent.
		if pos.revision != before {
			s.advanceCurrentRev(pos.revision)
			// Settle the revision before its events are sent: a watch that reads it
			// after subscribing gets everything above it from the stream.
			s.settle(&pos)
			live := server.EventBatch{CurrentRev: pos.revision, Events: sequential}.After(passEnd)
			if len(live.Events) > 0 {
				result <- live
			}
		}
	}
}

// inOrder moves pos over the events up to the first missing revision and
// returns those of them that watchers get: all but the fills.
func (s *SQLLog) inOrder(pos *pollPosition, events []*server.Event, compact int64) (sequential []*server.Event, fillFailed bool) {
	trace := logrus.IsLevelEnabled(logrus.TraceLevel)
	sequential = make([]*server.Event, 0, len(events))
	for _, event := range events {
		next := pos.revision + 1
		// A revision at or below the compact revision is not a gap: its row may have been
		// compacted by another server before we read it.
		if next <= compact {
			next = min(compact+1, event.KV.ModRevision)
		}
		// Ensure that we are notifying events in a sequential fashion. For example if we find row 4 before 3
		// we don't want to notify row 4 because 3 is essentially dropped forever.
		// A missing revision is passed only once its row or its fill is visible: an insert
		// that commits late would otherwise show up below a revision watchers have seen.
		if event.KV.ModRevision != next {
			if trace {
				logrus.Tracef("MODREVISION GAP: expected %v, got %v", next, event.KV.ModRevision)
			}
			return sequential, s.closeGap(pos, next) != nil
		}

		pos.revision = event.KV.ModRevision
		fill := s.d.IsFill(event.KV.Key)
		if !fill {
			sequential = append(sequential, event)
		}
		if trace {
			logrus.Tracef("BROADCAST %s, revision=%d, delete=%v, fill=%v", event.KV.Key, event.KV.ModRevision, event.Delete, fill)
		}
	}
	return sequential, false
}

// closeGap asks for a quick retry the first time the revision next is found
// missing, and for a fill from the second time on.
func (s *SQLLog) closeGap(pos *pollPosition, next int64) error {
	if pos.skip != next {
		// This is the first time we have encountered this missing revision, so
		// trigger a quick retry for simple out of order events
		pos.skip, pos.skipSince, pos.skipWarned = next, time.Now(), time.Time{}
		select {
		case s.notify <- next:
		default:
		}
		// Some drivers increment the revision sequence at the start of the insert
		// transaction, but the row does not become visible to us until the transaction
		// completes. This looks like a skip, but creating a fill too quickly
		// will cause the insert to fail and the transaction to roll back. Allow the
		// driver to inject an extra delay into the retry before filling.
		s.d.FillRetryDelay(s.ctx)
		return nil
	}
	if err := s.fill(next); err != nil {
		logrus.Tracef("FILL FAILED, revision=%d, err=%v", next, err)
		warnStanding(pos, err)
		return err
	}
	logrus.Tracef("FILL, revision=%d", next)
	select {
	case s.notify <- next:
	default:
	}
	return nil
}

// warnStanding says in the log, once a gapWarnInterval, that the poll loop
// stands on a missing revision it cannot fill.
func warnStanding(pos *pollPosition, fillErr error) {
	stood := time.Since(pos.skipSince)
	if stood < gapWarnAfter {
		return
	}
	if !pos.skipWarned.IsZero() && time.Since(pos.skipWarned) < gapWarnInterval {
		return
	}
	pos.skipWarned = time.Now()
	logrus.Warnf("POLL has stood on the missing revision %d for %s: no event above it is sent and compaction is held at it; last error of the fill: %v", pos.skip, stood.Round(time.Second), fillErr)
}

// passCompacted moves the initial pass on when it finds no row above its
// position: the rows up to the compact revision were compacted meanwhile.
func (s *SQLLog) passCompacted(pos *pollPosition) {
	compact, err := s.d.GetCompactRevision(s.ctx)
	if err != nil || compact <= pos.revision {
		return
	}
	pos.revision = min(compact, pos.passEnd)
	s.settle(pos)
}

// settle raises the settled revision to the position of the loop. The first
// time the position is at passEnd or past it, the initial pass is over.
func (s *SQLLog) settle(pos *pollPosition) {
	ready := pos.revision >= pos.passEnd
	s.settled.advance(pos.revision, ready)
	if ready && !pos.passed {
		pos.passed = true
		logrus.Infof("POLL read the log from revision %d to %d in %s before sending events", pos.passStart, pos.revision, time.Since(pos.started).Round(time.Millisecond))
	}
}

func (s *SQLLog) fill(revision int64) error {
	ctx, cancel := context.WithTimeout(s.ctx, fillTimeout)
	defer cancel()
	return s.d.Fill(ctx, revision)
}

// checkRevision validates that the requested revision is within the compact and current revisions
func (s *SQLLog) checkRevision(ctx context.Context, revision, compact, current int64) error {
	if current == 0 {
		return server.ErrGRPCUnhealthy
	}

	if revision > 0 && revision < compact {
		return server.ErrCompacted
	}

	if revision > current {
		return server.ErrFutureRev
	}

	return nil
}

func (s *SQLLog) notifyRevision(revision int64) {
	s.advanceCurrentRev(revision)
	select {
	case s.notify <- revision:
	default:
	}
}

func (s *SQLLog) Count(ctx context.Context, key, end string, revision int64) (int64, int64, error) {
	key = s.d.TranslateStartKey(key)

	if revision == 0 {
		return s.d.CountCurrent(ctx, key, end)
	}

	rev, compact, rows, err := s.d.Count(ctx, key, end, revision)
	if err != nil {
		return 0, 0, err
	}
	if revision > rev {
		return rev, 0, server.ErrFutureRev
	}
	if revision < compact {
		return rev, 0, server.ErrCompacted
	}
	return rev, rows, nil
}

func (s *SQLLog) Append(ctx context.Context, event *server.Event) (int64, error) {
	e := *event
	if e.KV == nil {
		e.KV = &server.KeyValue{}
	}
	if e.PrevKV == nil {
		e.PrevKV = &server.KeyValue{}
	}

	rev, err := s.d.Insert(ctx, e.KV.Key,
		e.Create,
		e.Delete,
		e.PrevKV.ModRevision,
		e.KV.Lease,
		e.KV.Value,
	)
	if err != nil {
		return 0, err
	}

	// notify the polling loop of the new revision.
	s.notifyRevision(rev)

	return rev, nil
}

// advanceCurrentRev raises currentRev to rev but never lowers it.
func (s *SQLLog) advanceCurrentRev(rev int64) {
	for {
		current := s.currentRev.Load()
		if current >= rev || s.currentRev.CompareAndSwap(current, rev) {
			return
		}
	}
}

type row struct {
	currentRev     sql.NullInt64
	compactRev     sql.NullInt64
	id             sql.NullInt64
	name           sql.NullString
	created        sql.NullBool
	deleted        sql.NullBool
	createRevision sql.NullInt64
	prevRevision   sql.NullInt64
	lease          sql.NullInt64
	value          []byte
	oldValue       []byte
	dests          [11]any
}

var rowPool = sync.Pool{
	New: func() any {
		r := new(row)
		r.dests[0] = &r.currentRev
		r.dests[1] = &r.compactRev
		r.dests[2] = &r.id
		r.dests[3] = &r.name
		r.dests[4] = &r.created
		r.dests[5] = &r.deleted
		r.dests[6] = &r.createRevision
		r.dests[7] = &r.prevRevision
		r.dests[8] = &r.lease
		r.dests[9] = &r.value
		r.dests[10] = &r.oldValue
		return r
	},
}

// scan scans the current row's columns into a server.Event struct.
// If a valid event is scanned, the passed rev and compact vars are also updated.
func scan(rows *sql.Rows, rev *int64, compact *int64, val, prev bool) (*server.Event, error) {
	colCount := 9
	if val {
		colCount++
		if prev {
			colCount++
		}
	}
	r, ok := rowPool.Get().(*row)
	if !ok {
		return nil, errors.New("failed to get row from pool")
	}
	defer func() {
		r.value = nil
		r.oldValue = nil
		rowPool.Put(r)
	}()
	err := rows.Scan(r.dests[:colCount]...)
	if err != nil {
		return nil, err
	}

	*rev = r.currentRev.Int64
	*compact = r.compactRev.Int64

	if r.id.Valid {
		event := &server.Event{
			Create: r.created.Bool,
			Delete: r.deleted.Bool,
			KV: &server.KeyValue{
				Key:            r.name.String,
				Value:          r.value,
				CreateRevision: r.createRevision.Int64,
				ModRevision:    r.id.Int64,
				Lease:          r.lease.Int64,
			},
		}

		if event.Create {
			event.KV.CreateRevision = r.id.Int64
		} else if event.KV.ModRevision-1 >= *compact {
			// PrevKV should be nil if key revision is below the compact boundary; ref:
			// https://github.com/kubernetes/kubernetes/blob/v1.37.0/staging/src/k8s.io/apiserver/pkg/storage/etcd3/event.go#L66-L67
			event.PrevKV = &server.KeyValue{
				Key:            r.name.String,
				Value:          r.oldValue,
				CreateRevision: r.createRevision.Int64,
				ModRevision:    r.prevRevision.Int64,
				Lease:          r.lease.Int64,
			}
		}
		return event, nil
	}
	return nil, sql.ErrNoRows
}

// safeCompactRev ensures that we never compact the most recent 1000 revisions.
func safeCompactRev(targetCompactRev int64, currentRev int64, compactMinRetain int64) int64 {
	safeRev := currentRev - compactMinRetain
	if targetCompactRev < safeRev {
		safeRev = targetCompactRev
	}
	if safeRev < 0 {
		safeRev = 0
	}
	return safeRev
}

func (s *SQLLog) DbSize(ctx context.Context) (int64, error) {
	return s.d.GetSize(ctx)
}

func (s *SQLLog) Compact(ctx context.Context, targetCompactRev int64) (int64, error) {
	currentRev, _ := s.CurrentRevision(ctx, true)
	if targetCompactRev > currentRev {
		return 0, server.ErrFutureRev
	}
	// manual compact is a no-op unless automatic compaction is disabled
	manual := s.compactInterval <= 0
	if manual {
		// compact goes no further than the poll loop has reached: wait for it
		waitCtx, cancel := context.WithTimeout(ctx, s.compactTimeout)
		defer cancel()
		if err := s.WaitSettled(waitCtx, targetCompactRev); err != nil {
			return 0, fmt.Errorf("failed to wait for revision %d to be read before compaction: %w", targetCompactRev, err)
		}
	}
	compactRev, _ := s.CompactRevision(s.ctx)
	if targetCompactRev <= compactRev {
		return 0, server.ErrCompacted
	}
	if manual {
		s.compactIter(compactRev, targetCompactRev)
		return s.CurrentRevision(ctx, true)
	}
	return currentRev, nil
}
