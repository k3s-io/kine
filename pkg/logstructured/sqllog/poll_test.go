package sqllog

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/logstructured/fakedb"
	"github.com/k3s-io/kine/pkg/query"
	"github.com/k3s-io/kine/pkg/server"
	"github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
)

var errFill = errors.New("fill failed")

// startPoll starts the poll loop of a log over db and returns the channel it
// sends its batches to. The loop is stopped and awaited when the test ends.
func startPoll(t *testing.T, db server.Dialect) (*SQLLog, chan server.EventBatch) {
	t.Helper()
	return startPollWith(t, db, drivers.Config{})
}

// startPollWith is startPoll with the compaction settings of cfg.
func startPollWith(t *testing.T, db server.Dialect, cfg drivers.Config) (*SQLLog, chan server.EventBatch) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	wg := &sync.WaitGroup{}
	cfg.PollInterval = time.Second
	cfg.PollBatchSize = 500
	cfg.CompactBatchSize = 1000
	s := New(db, wg, &cfg)
	s.ctx = ctx
	events, err := s.startWatch()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		for range events {
		}
		wg.Wait()
	})
	return s, events
}

// sentWithin lets the given time pass and returns the revisions of the events
// the poll loop has sent by then. A fill among them fails the test.
func sentWithin(t *testing.T, events chan server.EventBatch, d time.Duration) []int64 {
	t.Helper()
	time.Sleep(d)
	var revisions []int64
	for {
		synctest.Wait()
		select {
		case batch := <-events:
			for _, event := range batch.Events {
				if strings.HasPrefix(event.KV.Key, "gap-") {
					t.Errorf("fill %s was sent to watchers", event.KV.Key)
				}
				revisions = append(revisions, event.KV.ModRevision)
			}
		default:
			return revisions
		}
	}
}

// waitSettled calls WaitSettled in the background and returns the channel its
// result is sent to.
func waitSettled(t *testing.T, s *SQLLog, rev int64) <-chan error {
	t.Helper()
	waiter, ok := any(s).(server.RevisionWaiter)
	if !ok {
		t.Fatal("SQLLog does not implement server.RevisionWaiter")
	}
	result := make(chan error, 1)
	go func() { result <- waiter.WaitSettled(t.Context(), rev) }()
	return result
}

// checkInterval is the compaction interval of the tests that compact.
const checkInterval = 5 * time.Minute

func wantSent(t *testing.T, got []int64, want ...int64) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("events sent: %v, want %v", got, want)
	}
}

// TestGapNotPassedWithoutRow: row 10 is not visible, row 11 is, and each poll
// query takes longer than a second. The event of row 11 is not sent until row 10
// or its fill is visible.
func TestGapNotPassedWithoutRow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := fakedb.New(t)
		db.PutRange(1, 9)
		db.QueryDelay = 1500 * time.Millisecond
		db.FillFunc = func(context.Context, int64) error { return errFill }
		_, events := startPoll(t, db)

		db.Put(11)
		wantSent(t, sentWithin(t, events, 10*time.Second))

		db.Put(10)
		wantSent(t, sentWithin(t, events, 10*time.Second), 10, 11)
	})
}

// TestGapPassedAfterFillInserted: Fill inserts the fill of revision 10.
// The event of row 11 is sent and the fill is not shown to watchers.
func TestGapPassedAfterFillInserted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := fakedb.New(t)
		db.PutRange(1, 9)
		_, events := startPoll(t, db)

		db.Put(11)
		wantSent(t, sentWithin(t, events, 5*time.Second), 11)
		if fills := db.Fills(); !slices.Equal(fills, []int64{10}) {
			t.Errorf("Fill called for %v, want [10]", fills)
		}
		if err := db.InsertFill(10); !errors.Is(err, fakedb.ErrTaken) {
			t.Errorf("revision 10 is not taken by a fill: %v", err)
		}
	})
}

// TestGapPassedAfterRowAppears: Fill answers that revision 10 is taken.
// The events of rows 10 and 11 are sent in order.
func TestGapPassedAfterRowAppears(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := fakedb.New(t)
		db.PutRange(1, 9)
		db.FillFunc = func(context.Context, int64) error {
			// The insert commits just before the fill: the revision is taken,
			// which PostgreSQL reports as success.
			db.Put(10)
			return nil
		}
		_, events := startPoll(t, db)

		db.Put(11)
		wantSent(t, sentWithin(t, events, 5*time.Second), 10, 11)
	})
}

// TestGapPassedWhenFillOnlyErrors: Fill always returns an error, as MySQL does
// for a taken revision, and row 10 has appeared. The events of rows 10 and 11 are sent.
func TestGapPassedWhenFillOnlyErrors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := fakedb.New(t)
		db.PutRange(1, 9)
		db.FillFunc = func(context.Context, int64) error {
			db.Put(10)
			return fakedb.ErrTaken
		}
		_, events := startPoll(t, db)

		db.Put(11)
		wantSent(t, sentWithin(t, events, 5*time.Second), 10, 11)
	})
}

// TestFillErrorIsRetriedNotSkipped: Fill fails twice and inserts the fill
// on the third call. The event of row 11 is sent after the third call, not before.
func TestFillErrorIsRetriedNotSkipped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := fakedb.New(t)
		db.PutRange(1, 9)
		db.FillFunc = func(context.Context, int64) error {
			if len(db.Fills()) < 3 {
				return errFill
			}
			return db.InsertFill(10)
		}
		_, events := startPoll(t, db)

		db.Put(11)
		// Each failed Fill waits for the next poll interval of one second.
		for range 10 {
			if len(db.Fills()) == 2 {
				break
			}
			wantSent(t, sentWithin(t, events, time.Second))
		}
		if fills := len(db.Fills()); fills != 2 {
			t.Fatalf("Fill called %d times in 10 seconds, want 2", fills)
		}
		wantSent(t, sentWithin(t, events, time.Second), 11)
		if fills := len(db.Fills()); fills != 3 {
			t.Errorf("Fill called %d times, want 3", fills)
		}
	})
}

// TestPollStandsWhileFillHangs: Fill does not answer for a minute. Each call is
// cut off after 2 seconds and repeated, the event of row 11 is not sent and
// WaitSettled(11) waits. When row 10 appears, the events of rows 10 and 11 are
// sent and neither is lost.
func TestPollStandsWhileFillHangs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := fakedb.New(t)
		db.PutRange(1, 9)
		var (
			mu        sync.Mutex
			fillTimes []time.Duration
		)
		db.FillFunc = func(ctx context.Context, _ int64) error {
			start := time.Now()
			select {
			case <-time.After(time.Minute):
			case <-ctx.Done():
			}
			mu.Lock()
			defer mu.Unlock()
			fillTimes = append(fillTimes, time.Since(start))
			return errFill
		}
		s, events := startPoll(t, db)
		settled := waitSettled(t, s, 11)

		db.Put(11)
		wantSent(t, sentWithin(t, events, 30*time.Second))
		mu.Lock()
		defer mu.Unlock()
		if len(fillTimes) < 5 {
			t.Errorf("Fill called %d times in 30 seconds, want it repeated at least 5 times", len(fillTimes))
		}
		for _, d := range fillTimes {
			if d != 2*time.Second {
				t.Fatalf("Fill calls lasted %v, want each cut off after 2s", fillTimes)
			}
		}
		select {
		case err := <-settled:
			t.Fatalf("WaitSettled(11) returned %v while revision 10 has no row", err)
		default:
		}

		mu.Unlock()
		db.Put(10)
		wantSent(t, sentWithin(t, events, 5*time.Second), 10, 11)
		mu.Lock()
		synctest.Wait()
		select {
		case err := <-settled:
			if err != nil {
				t.Errorf("WaitSettled(11) returned %v", err)
			}
		default:
			t.Error("WaitSettled(11) still waits after the events of rows 10 and 11 were sent")
		}
	})
}

// TestWaitSettledHonoursContext: the context of WaitSettled expires before
// the revision is settled. It returns the context error and leaves nothing waiting.
func TestWaitSettledHonoursContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := fakedb.New(t)
		db.PutRange(1, 9)
		s, _ := startPoll(t, db)

		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		start := time.Now()
		err := s.WaitSettled(ctx, 10)
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 3*time.Second {
			t.Fatalf("WaitSettled(10) returned %v after %v, want the deadline error after 3s", err, time.Since(start))
		}
		if err := s.WaitSettled(t.Context(), 9); err != nil {
			t.Errorf("WaitSettled(9) returned %v, want nil: revision 9 is settled", err)
		}
		// Nothing is left waiting: the bubble fails the test if a goroutine
		// of WaitSettled outlives it.
	})
}

// TestInitialPassFillsOldGaps: at start there is a gap below the current
// revision. Fill is called for it, WaitSettled and SettledRevision do not return
// before the initial pass ends, and the events of the pass are not sent to watchers.
func TestInitialPassFillsOldGaps(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := fakedb.New(t)
		db.PutRange(6, 14)
		db.PutRange(16, 20)
		db.CompactTo(5)
		db.FillFunc = func(context.Context, int64) error {
			if len(db.Fills()) < 3 {
				return errFill
			}
			return db.InsertFill(15)
		}
		s, events := startPoll(t, db)
		below := waitSettled(t, s, 14)
		revision := make(chan int64, 1)
		go func() {
			rev, err := s.SettledRevision(t.Context())
			if err != nil {
				t.Error(err)
			}
			revision <- rev
		}()

		for range 10 {
			if len(db.Fills()) == 2 {
				break
			}
			wantSent(t, sentWithin(t, events, time.Second))
		}
		if fills := db.Fills(); !slices.Equal(fills, []int64{15, 15}) {
			t.Fatalf("Fill called for %v in 10 seconds, want [15 15]", fills)
		}
		select {
		case err := <-below:
			t.Fatalf("WaitSettled(14) returned %v before the initial pass ended", err)
		case rev := <-revision:
			t.Fatalf("SettledRevision returned %d before the initial pass ended", rev)
		default:
		}

		wantSent(t, sentWithin(t, events, 5*time.Second))
		if err := <-below; err != nil {
			t.Errorf("WaitSettled(14) returned %v", err)
		}
		if rev := <-revision; rev != 20 {
			t.Errorf("SettledRevision is %d after the initial pass, want 20", rev)
		}
		if first := db.Queries()[0]; first != 5 {
			t.Errorf("the initial pass read the log after revision %d, want 5, the compact revision", first)
		}

		db.Put(21)
		wantSent(t, sentWithin(t, events, 5*time.Second), 21)
	})
}

// TestCompactedNumbersAreNotGaps: during the initial pass the compact
// revision grows and rows below it disappear. Fill is not called for them and
// the pass reaches its end.
func TestCompactedNumbersAreNotGaps(t *testing.T) {
	for name, tc := range map[string]struct {
		compactTo int64
		removed   []int64
	}{
		"rows above the compact revision are left": {compactTo: 20, removed: []int64{11, 12, 13, 14, 15}},
		"the compact revision is the last row":     {compactTo: 30, removed: []int64{11, 12, 13, 14, 15}},
		"every row of the tail is removed":         {compactTo: 30, removed: revisions(11, 30)},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				db := fakedb.New(t)
				db.PutRange(1, 9)
				db.PutRange(11, 30)
				// The pass stands on the gap 10 when another server compacts.
				db.FillFunc = func(context.Context, int64) error {
					db.CompactTo(tc.compactTo, tc.removed...)
					return errFill
				}
				s, events := startPoll(t, db)

				wantSent(t, sentWithin(t, events, 10*time.Second))
				if fills := db.Fills(); !slices.Equal(fills, []int64{10}) {
					t.Errorf("Fill called for %v, want [10]: no call for a compacted revision", fills)
				}
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				if rev, err := s.SettledRevision(ctx); err != nil || rev != 30 {
					t.Errorf("SettledRevision is %d, %v; want 30: the pass has to reach its end", rev, err)
				}
			})
		})
	}
}

func revisions(first, last int64) []int64 {
	var result []int64
	for rev := first; rev <= last; rev++ {
		result = append(result, rev)
	}
	return result
}

// TestSettledRevisionFailsWithoutPoll: the poll loop is not running, because
// it could not start or has stopped. SettledRevision returns an error at once
// instead of waiting for a pass nobody makes.
func TestSettledRevisionFailsWithoutPoll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := fakedb.New(t)
		db.PutRange(1, 9)
		wg := &sync.WaitGroup{}
		s := New(db, wg, &drivers.Config{PollInterval: time.Second, PollBatchSize: 500})
		start := time.Now()
		wantNoPoll := func(when string) {
			t.Helper()
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			_, err := s.SettledRevision(ctx)
			if err == nil || errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("SettledRevision %s returned %v, want an error at once", when, err)
			}
		}
		wantNoPoll("before the poll started")

		ctx, cancel := context.WithCancel(t.Context())
		s.ctx = ctx
		events, err := s.startWatch()
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Second)
		if rev, err := s.SettledRevision(t.Context()); err != nil || rev != 9 {
			t.Errorf("SettledRevision of a running poll is %d, %v; want 9", rev, err)
		}
		cancel()
		for range events {
		}
		wg.Wait()
		wantNoPoll("after the poll stopped")
		if waited := time.Since(start); waited != 5*time.Second {
			t.Errorf("the test took %v, want 5s: SettledRevision waited", waited)
		}
	})
}

// startedLog starts a log over db the way a driver does, by Start, and stops
// and awaits it when the test ends.
func startedLog(t *testing.T, db *fakedb.DB, cfg drivers.Config) (*SQLLog, error) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	wg := &sync.WaitGroup{}
	cfg.PollInterval = time.Second
	cfg.PollBatchSize = 500
	cfg.CompactBatchSize = 1000
	s := New(db, wg, &cfg)
	err := s.Start(ctx)
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
	return s, err
}

// TestPollStartsWithTheLog: the log is started and no watch is opened.
// SettledRevision answers once the log that was there is read, and WaitSettled
// returns for a row written later.
func TestPollStartsWithTheLog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := fakedb.New(t)
		db.PutRange(1, 9)
		s, err := startedLog(t, db, drivers.Config{})
		if err != nil {
			t.Fatal(err)
		}

		if rev, err := s.SettledRevision(t.Context()); err != nil || rev != 9 {
			t.Fatalf("SettledRevision of a started log is %d, %v; want 9", rev, err)
		}
		db.Put(10)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		if err := s.WaitSettled(ctx, 10); err != nil {
			t.Fatalf("WaitSettled(10) returned %v, want nil within 5s of the row", err)
		}
	})
}

// TestFailedStartLeavesNoCompactor: the compact revision cannot be read at
// start and the log is compacted on an interval. Start fails with that error
// and the settled revision is refused at once. A watch opened when the database
// answers again starts the poll loop, and each interval compacts once: the
// failed start has left no compaction loop behind.
func TestFailedStartLeavesNoCompactor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		errDown := errors.New("database is down")
		var down atomic.Bool
		down.Store(true)
		db := fakedb.New(t)
		db.PutRange(1, 9)
		db.FailFunc = func(method string) error {
			if down.Load() && method == "GetCompactRevision" {
				return errDown
			}
			return nil
		}
		s, err := startedLog(t, db, drivers.Config{CompactInterval: checkInterval})
		if !errors.Is(err, errDown) {
			t.Fatalf("Start returned %v, want %v", err, errDown)
		}
		if _, err := s.SettledRevision(t.Context()); !errors.Is(err, errPollNotRunning) {
			t.Fatalf("SettledRevision after a failed start returned %v, want %v", err, errPollNotRunning)
		}

		down.Store(false)
		s.Watch(t.Context())
		if rev, err := s.SettledRevision(t.Context()); err != nil || rev != 9 {
			t.Fatalf("SettledRevision after the watch is %d, %v; want 9", rev, err)
		}
		time.Sleep(checkInterval + time.Second)
		synctest.Wait()
		if n := db.Transactions(); n != 1 {
			t.Errorf("%d compactions in one interval, want 1", n)
		}
	})
}

// TestCompactionStaysBelowGap: the poll stands on the missing revision 10 and
// the rows 11-31 are visible. A client that asks for a compaction up to
// revision 20 gets an error once the time for it has run out, and nothing is
// compacted. The compaction on an interval goes as far as revision 9, which the
// poll has reached: revision 10 stays a gap and nothing is sent until its row
// is visible.
func TestCompactionStaysBelowGap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := fakedb.New(t)
		db.PutRange(1, 9)
		db.FillFunc = func(context.Context, int64) error { return errFill }
		s, events := startPollWith(t, db, drivers.Config{CompactTimeout: 5 * time.Second})
		db.PutRange(11, 30)
		// A write through this server makes revision 31 its current one.
		if rev, err := s.Append(t.Context(), &server.Event{KV: &server.KeyValue{Key: fakedb.Key(31)}}); err != nil || rev != 31 {
			t.Fatalf("append returned revision %d, %v; want 31", rev, err)
		}
		wantSent(t, sentWithin(t, events, 5*time.Second))

		if _, err := s.Compact(t.Context(), 20); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("compaction above the gap returned %v, want %v", err, context.DeadlineExceeded)
		}
		if compact, _ := db.GetCompactRevision(t.Context()); compact != 0 {
			t.Errorf("the log was compacted to revision %d by a request that failed, want 0", compact)
		}

		s.compactIter(0, 20)
		if compact, _ := db.GetCompactRevision(t.Context()); compact != 9 {
			t.Errorf("the log was compacted to revision %d, want 9, where the poll stands", compact)
		}
		wantSent(t, sentWithin(t, events, 10*time.Second))

		db.Put(10)
		wantSent(t, sentWithin(t, events, 5*time.Second), revisions(10, 31)...)
	})
}

// TestCompactionWaitsForPoll: a client compacts to the revision it has just
// written, which the poll has not read yet. The log is compacted to that very
// revision and not to the one the poll was at.
func TestCompactionWaitsForPoll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := fakedb.New(t)
		db.PutRange(1, 9)
		db.QueryDelay = 500 * time.Millisecond
		s, events := startPollWith(t, db, drivers.Config{CompactTimeout: 5 * time.Second})
		wantSent(t, sentWithin(t, events, 5*time.Second))

		rev, err := s.Append(t.Context(), &server.Event{KV: &server.KeyValue{Key: fakedb.Key(10)}})
		if err != nil || rev != 10 {
			t.Fatalf("append returned revision %d, %v; want 10", rev, err)
		}
		if _, err := s.Compact(t.Context(), rev); err != nil {
			t.Fatal(err)
		}
		if compact, _ := db.GetCompactRevision(t.Context()); compact != rev {
			t.Errorf("the log was compacted to revision %d, want %d", compact, rev)
		}
		wantSent(t, sentWithin(t, events, 5*time.Second), 10)
	})
}

// TestCompactionByAnotherServerDuringWait: while a compaction to revision 10
// waits for the poll, another server compacts to revision 5. The log is still
// compacted to revision 10.
func TestCompactionByAnotherServerDuringWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := fakedb.New(t)
		db.PutRange(1, 9)
		db.QueryDelay = 500 * time.Millisecond
		s, events := startPollWith(t, db, drivers.Config{CompactTimeout: 5 * time.Second})
		wantSent(t, sentWithin(t, events, 5*time.Second))

		if _, err := s.Append(t.Context(), &server.Event{KV: &server.KeyValue{Key: fakedb.Key(10)}}); err != nil {
			t.Fatal(err)
		}
		time.AfterFunc(100*time.Millisecond, func() { db.CompactTo(5) })
		if _, err := s.Compact(t.Context(), 10); err != nil {
			t.Fatal(err)
		}
		if compact, _ := db.GetCompactRevision(t.Context()); compact != 10 {
			t.Errorf("the log was compacted to revision %d, want 10", compact)
		}
		wantSent(t, sentWithin(t, events, 5*time.Second), 10)
	})
}

// queriesAfterStop counts the queries of the log made after its context was
// cancelled and holds the second one back for good: a loop that goes on
// querying would otherwise never let the test see it.
type queriesAfterStop struct {
	*fakedb.DB
	count atomic.Int32
}

func (d *queriesAfterStop) QueryAfter(ctx context.Context, stmt *query.Stmt, rev int64) (*sql.Rows, error) {
	if ctx.Err() == nil {
		return d.DB.QueryAfter(ctx, stmt, rev)
	}
	if d.count.Add(1) > 1 {
		select {}
	}
	return nil, ctx.Err()
}

// TestPollEndsWhenStoppedBetweenFullBatches: the log is stopped while the
// poll reads it again at once, without waiting, after a full batch. The poll
// loop ends without another query.
func TestPollEndsWhenStoppedBetweenFullBatches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := &queriesAfterStop{DB: fakedb.New(t)}
		db.PutRange(1, 9)
		ctx, cancel := context.WithCancel(t.Context())
		wg := &sync.WaitGroup{}
		s := New(db, wg, &drivers.Config{PollInterval: time.Second, PollBatchSize: 500})
		s.ctx = ctx
		events, err := s.startWatch()
		if err != nil {
			t.Fatal(err)
		}
		wantSent(t, sentWithin(t, events, 1500*time.Millisecond))

		// The poll sees the gap at revision 10 in a full batch half a second
		// from here and reads the log again at once; that query is under way
		// when the log is stopped.
		db.QueryDelay = time.Second
		db.PutRange(11, 600)
		time.Sleep(2 * time.Second)
		cancel()
		synctest.Wait()
		if n := db.count.Load(); n != 0 {
			t.Fatalf("the poll loop queried the log %d times after it was stopped, want 0", n)
		}
		for range events {
		}
		wg.Wait()
	})
}

// TestFillErrorWaitsForNextPoll: the poll stands on the missing revision 10
// with a full batch of rows behind it, and Fill fails at once. The log is read
// again once per poll interval, not in a tight loop.
func TestFillErrorWaitsForNextPoll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := fakedb.New(t)
		db.PutRange(1, 9)
		db.QueryDelay = 100 * time.Millisecond
		db.FillFunc = func(context.Context, int64) error { return errFill }
		_, events := startPoll(t, db)
		wantSent(t, sentWithin(t, events, 1500*time.Millisecond))
		before := len(db.Queries())

		db.PutRange(11, 600)
		wantSent(t, sentWithin(t, events, 10*time.Second))
		// One query at each of the 10 poll intervals, and two more right after
		// the gap is first seen: the quick retry and the one its notice wakes.
		if n := len(db.Queries()) - before; n != 12 {
			t.Errorf("the log was read %d times in 10 poll intervals, want 12", n)
		}
	})
}

// TestInitialPassIsLoggedOnce: the log is read from the compact revision 5 to
// the revision 40 that was current at start, with a gap filled on the way.
// One line of the log says so when the pass ends, with both revisions and the
// time it took, and none follows for the rows read later.
func TestInitialPassIsLoggedOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logger := logrus.StandardLogger()
		hook := logtest.NewLocal(logger)
		t.Cleanup(func() { logger.ReplaceHooks(logrus.LevelHooks{}) })
		infos := func() []string {
			var messages []string
			for _, entry := range hook.AllEntries() {
				if entry.Level == logrus.InfoLevel {
					messages = append(messages, entry.Message)
				}
			}
			return messages
		}

		db := fakedb.New(t)
		db.PutRange(6, 19)
		db.PutRange(21, 40)
		db.CompactTo(5)
		db.QueryDelay = time.Second
		_, events := startPoll(t, db)

		// The first poll interval prepares the query; then three queries of a
		// second each: the rows up to the gap at 20, the gap again and its
		// fill, the rest. The pass ends 5 seconds after the start.
		wantSent(t, sentWithin(t, events, 4900*time.Millisecond))
		if got := infos(); len(got) != 0 {
			t.Fatalf("logged before the pass ended: %q", got)
		}
		wantSent(t, sentWithin(t, events, time.Second))
		db.Put(41)
		wantSent(t, sentWithin(t, events, 10*time.Second), 41)
		want := []string{"POLL read the log from revision 5 to 40 in 5s before sending events"}
		if got := infos(); !slices.Equal(got, want) {
			t.Errorf("logged %q, want %q", got, want)
		}
	})
}

// TestCompactRevisionItselfIsNotGap: the revision right after the place of
// the poll is the compact revision and has no row. Fill is not called for it
// and the event after it is sent.
func TestCompactRevisionItselfIsNotGap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := fakedb.New(t)
		db.PutRange(1, 9)
		_, events := startPoll(t, db)
		wantSent(t, sentWithin(t, events, 5*time.Second))

		db.CompactTo(10)
		db.Put(11)
		wantSent(t, sentWithin(t, events, 5*time.Second), 11)
		if fills := db.Fills(); len(fills) != 0 {
			t.Errorf("Fill called for %v, want no call: revision 10 is the compact revision", fills)
		}
	})
}

// TestCurrentRevisionDuringInitialPass: the initial pass stands on the
// missing revision 20 while the database is at revision 40. The current
// revision of the log is 40 and not the place of the pass.
func TestCurrentRevisionDuringInitialPass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := fakedb.New(t)
		db.PutRange(6, 19)
		db.PutRange(21, 40)
		db.CompactTo(5)
		db.FillFunc = func(context.Context, int64) error { return errFill }
		s, events := startPoll(t, db)
		wantSent(t, sentWithin(t, events, 5*time.Second))

		if rev, err := s.CurrentRevision(t.Context(), true); err != nil || rev != 40 {
			t.Errorf("the current revision is %d, %v; want 40", rev, err)
		}
	})
}

// failingQueries lets the given number of queries of the log through and
// fails the rest, each after a tenth of a second.
type failingQueries struct {
	*fakedb.DB
	armed  atomic.Bool
	good   atomic.Int32
	failed atomic.Int32
}

func (d *failingQueries) QueryAfter(ctx context.Context, stmt *query.Stmt, rev int64) (*sql.Rows, error) {
	if !d.armed.Load() || d.good.Add(-1) >= 0 {
		return d.DB.QueryAfter(ctx, stmt, rev)
	}
	d.failed.Add(1)
	select {
	case <-time.After(100 * time.Millisecond):
	case <-ctx.Done():
	}
	return nil, errors.New("database is down")
}

// TestQueryErrorWaitsForNextPoll: the database goes down right after the poll
// has read a full batch. The poll loop asks again at the pace of its interval,
// not in a tight loop.
func TestQueryErrorWaitsForNextPoll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := &failingQueries{DB: fakedb.New(t)}
		db.PutRange(1, 9)
		db.FillFunc = func(context.Context, int64) error { return errFill }
		_, events := startPoll(t, db)
		wantSent(t, sentWithin(t, events, 1500*time.Millisecond))

		// One more query reads the full batch behind the gap at revision 10.
		db.PutRange(11, 600)
		db.good.Store(1)
		db.armed.Store(true)
		wantSent(t, sentWithin(t, events, 10*time.Second))
		// At most one query in a poll interval of a second, and the retry
		// right after the gap is first seen.
		if n := db.failed.Load(); n > 11 {
			t.Errorf("the log was queried %d times in 10 poll intervals of a database that is down, want 11 at most", n)
		}
	})
}

// TestBrokenReadIsNotTakenForWholeLog: the connection is lost after 5 of the
// 20 rows of a read of the log. The read fails; its 5 rows are not handed out
// as all there is.
func TestBrokenReadIsNotTakenForWholeLog(t *testing.T) {
	db := fakedb.New(t)
	db.PutRange(1, 20)
	s := New(db, &sync.WaitGroup{}, &drivers.Config{})
	db.BrokenAfter = 5

	batch, err := s.After(t.Context(), "", "", 0, 0)
	if !errors.Is(err, fakedb.ErrBroken) {
		t.Errorf("the read of a log cut after 5 rows returned %d events and the error %v, want %v", len(batch.Events), err, fakedb.ErrBroken)
	}
}
