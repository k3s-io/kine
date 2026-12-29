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

type SQLLog struct {
	sync.RWMutex

	d                     server.Dialect
	wg                    *sync.WaitGroup
	broadcaster           broadcaster.Broadcaster
	ctx                   context.Context
	notify                chan int64
	currentRev            atomic.Int64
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
	return s.compactStart(s.ctx)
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
	// A failed query makes Next return false, same as the last row.
	// Without this, List and After treat the short batch as complete.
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

	c := make(chan server.EventBatch)
	s.wg.Add(1)
	go s.poll(c, pollStart)
	return c, nil
}

func (s *SQLLog) poll(result chan server.EventBatch, pollStart int64) {
	var (
		stmt         *query.Stmt
		skip         int64
		skipTime     time.Time
		waitForMore  = true
		pollRevision = pollStart
		trace        = logrus.IsLevelEnabled(logrus.TraceLevel)
		wait         = time.NewTicker(s.pollInterval)
	)

	defer func() {
		wait.Stop()
		close(result)
		if stmt != nil {
			stmt.Close()
		}
		s.wg.Done()
		logrus.Trace("POLL STOP")
	}()

	logrus.Tracef("POLL START interval=%s", s.pollInterval)
	for {
		if waitForMore {
			select {
			case <-s.ctx.Done():
				return
			case check := <-s.notify:
				if check <= pollRevision {
					continue
				}
			case <-wait.C:
			}
		}

		if stmt == nil {
			var err error
			stmt, err = s.d.PrepareAfter(s.ctx, s.pollBatchSize)
			if err != nil {
				logrus.Errorf("Failed to prepare to list latest changes: %v", err)
			}
			continue
		}

		rows, err := s.d.QueryAfter(s.ctx, stmt, pollRevision)
		if err != nil {
			if !errors.Is(err, context.Canceled) {
				logrus.Errorf("Failed to list latest changes: %v", err)
			}
			if stmt != nil {
				stmt.Close()
				stmt = nil
			}
			continue
		}

		batch, _, err := RowsToEvents(rows, true, true)
		waitForMore = int64(len(batch.Events)) < s.pollBatchSize
		if err != nil {
			logrus.Errorf("Failed to convert rows to events: %v", err)
			continue
		}

		if trace {
			logrus.Tracef("POLL AFTER %d, limit=%d, events=%d", pollRevision, s.pollBatchSize, len(batch.Events))
		}

		if len(batch.Events) == 0 {
			continue
		}

		var (
			rev        = pollRevision
			saveLast   = false
			sequential = make([]*server.Event, 0, len(batch.Events))
		)

		for _, event := range batch.Events {
			next := rev + 1
			// Ensure that we are notifying events in a sequential fashion. For example if we find row 4 before 3
			// we don't want to notify row 4 because 3 is essentially dropped forever.
			if event.KV.ModRevision != next {
				if trace {
					logrus.Tracef("MODREVISION GAP: expected %v, got %v", next, event.KV.ModRevision)
				}
				if canSkipRevision(next, skip, skipTime) {
					// This situation should never happen, but we have it here as a fallback just for unknown reasons
					// we don't want to pause all watches forever
					logrus.Errorf("GAP %s, revision=%d, delete=%v, next=%d", event.KV.Key, event.KV.ModRevision, event.Delete, next)
				} else if skip != next {
					// This is the first time we have encountered this missing revision, so record time start
					// and trigger a quick retry for simple out of order events
					skip = next
					skipTime = time.Now()
					select {
					case s.notify <- next:
					default:
					}
					// Some drivers increment the revision sequence at the start of the insert
					// transaction, but the row does not become visible to us until the transaction
					// completes. This looks like a skip, but creating a fill record too quickly
					// will cause the insert to fail and the transaction to roll back. Allow the
					// driver to inject an extra delay into the retry before filling.
					s.d.FillRetryDelay(s.ctx)
					break
				} else {
					if err := s.d.Fill(s.ctx, next); err == nil {
						if trace {
							logrus.Tracef("FILL, revision=%d, err=%v", next, err)
						}
						select {
						case s.notify <- next:
						default:
						}
					} else {
						if trace {
							logrus.Tracef("FILL FAILED, revision=%d, err=%v", next, err)
						}
					}
					break
				}
			}

			// we have done something now that we should save the last revision.  We don't save here now because
			// the next loop could fail leading to saving the reported revision without reporting it.  In practice this
			// loop right now has no error exit so the next loop shouldn't fail, but if we for some reason add a method
			// that returns error, that would be a tricky bug to find.  So instead we only save the last revision at
			// the same time we write to the channel.
			saveLast = true
			rev = event.KV.ModRevision
			if s.d.IsFill(event.KV.Key) {
				if trace {
					logrus.Tracef("BROADCAST SKIPPED FOR FILL %s, revision=%d, delete=%v", event.KV.Key, event.KV.ModRevision, event.Delete)
				}
			} else {
				sequential = append(sequential, event)
				if trace {
					logrus.Tracef("BROADCAST %s, revision=%d, delete=%v", event.KV.Key, event.KV.ModRevision, event.Delete)
				}
			}
		}

		if saveLast {
			s.advanceCurrentRev(rev)
			pollRevision = rev
			if len(sequential) > 0 {
				result <- server.EventBatch{CurrentRev: pollRevision, Events: sequential}
			}
		}
	}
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

func canSkipRevision(rev, skip int64, skipTime time.Time) bool {
	return rev == skip && time.Since(skipTime) > time.Second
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
	compactRev, _ := s.CompactRevision(s.ctx)
	if targetCompactRev <= compactRev {
		return 0, server.ErrCompacted
	}
	// manual compact is a no-op unless automatic compaction is disabled
	if s.compactInterval <= 0 {
		s.compactIter(compactRev, targetCompactRev)
		return s.CurrentRevision(ctx, true)
	}
	return currentRev, nil
}
