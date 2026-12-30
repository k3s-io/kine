package logstructured

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/logstructured/fakedb"
	"github.com/k3s-io/kine/pkg/logstructured/sqllog"
	"github.com/k3s-io/kine/pkg/server"
)

var errFill = errors.New("fill failed")

// startLog starts a SQL log over db and with it the poll loop.
func startLog(t *testing.T, db *fakedb.DB) (*LogStructured, *sqllog.SQLLog) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	wg := &sync.WaitGroup{}
	log := sqllog.New(db, wg, &drivers.Config{PollInterval: time.Second, PollBatchSize: 500, CompactBatchSize: 1000})
	if err := log.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
	return New(log), log
}

// openWatch opens a watch in the background: opening waits for the poll loop.
func openWatch(t *testing.T, l *LogStructured, revision int64) <-chan server.WatchResult {
	t.Helper()
	opened := make(chan server.WatchResult, 1)
	go func() { opened <- l.Watch(t.Context(), revision) }()
	return opened
}

// receivedWithin lets the given time pass and returns the revisions of the
// events the watch has received by then.
func receivedWithin(t *testing.T, wr server.WatchResult, d time.Duration) []int64 {
	t.Helper()
	time.Sleep(d)
	var revisions []int64
	for {
		synctest.Wait()
		select {
		case batch := <-wr.Eventc:
			for _, event := range batch.Events {
				revisions = append(revisions, event.KV.ModRevision)
			}
		case err := <-wr.Errorc:
			t.Fatalf("watch failed: %v", err)
		default:
			return revisions
		}
	}
}

func wantReceived(t *testing.T, got []int64, first, last int64) {
	t.Helper()
	var want []int64
	for rev := first; rev <= last; rev++ {
		want = append(want, rev)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("events received: %v, want %v", got, want)
	}
}

// standOnGap starts the log on rows 1-9 and commits the rows 11 to last, so
// that its poll loop stands on the missing revision 10, which Fill cannot fill
// while its insert is open.
func standOnGap(t *testing.T, db *fakedb.DB, last int64) *LogStructured {
	t.Helper()
	db.PutRange(1, 9)
	db.FillFunc = func(context.Context, int64) error { return errFill }
	l, _ := startLog(t, db)
	wantReceived(t, receivedWithin(t, <-openWatch(t, l, 0), 5*time.Second), 1, 0)
	db.PutRange(11, last)
	return l
}

// TestWatchStartSeesLateCommit: a watch is opened while a row with a lower
// revision is not committed yet. Its event arrives.
// Every event from the start revision arrives exactly once, in order.
func TestWatchStartSeesLateCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := fakedb.New(t)
		l := standOnGap(t, db, 11)

		wr := <-openWatch(t, l, 10)
		wantReceived(t, receivedWithin(t, wr, 5*time.Second), 1, 0)

		db.Put(10)
		wantReceived(t, receivedWithin(t, wr, 5*time.Second), 10, 11)
	})
}

// TestWatchOpenedWhilePollStandsOnGap: the poll stands on the gap 10, rows
// 11-60 are visible, a watch is opened from revision 30. After row 10 appears the
// events 30-60 arrive, each once.
func TestWatchOpenedWhilePollStandsOnGap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := fakedb.New(t)
		l := standOnGap(t, db, 60)

		wr := <-openWatch(t, l, 30)
		wantReceived(t, receivedWithin(t, wr, 5*time.Second), 1, 0)

		db.Put(10)
		wantReceived(t, receivedWithin(t, wr, 5*time.Second), 30, 60)
	})
}

// TestWatchOpenedDuringInitialPass: a watch is opened during the initial pass
// from a revision inside the tail. It opens only when the pass has ended.
// Every event from the start revision arrives exactly once, in order.
func TestWatchOpenedDuringInitialPass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := fakedb.New(t)
		db.PutRange(6, 19)
		db.PutRange(21, 40)
		db.CompactTo(5)
		var fillable atomic.Bool
		db.FillFunc = func(_ context.Context, revision int64) error {
			if !fillable.Load() {
				return errFill
			}
			return db.InsertFill(revision)
		}
		l, _ := startLog(t, db)

		opened := openWatch(t, l, 30)
		time.Sleep(10 * time.Second)
		synctest.Wait()
		select {
		case <-opened:
			t.Fatal("the watch opened while the initial pass stood on revision 20")
		default:
		}

		fillable.Store(true)
		time.Sleep(5 * time.Second)
		synctest.Wait()
		var wr server.WatchResult
		select {
		case wr = <-opened:
		default:
			t.Fatal("the watch did not open after the initial pass ended")
		}
		if wr.CurrentRevision != 40 {
			t.Errorf("the watch opened at revision %d, want 40", wr.CurrentRevision)
		}
		wantReceived(t, receivedWithin(t, wr, time.Second), 30, 40)

		db.Put(41)
		wantReceived(t, receivedWithin(t, wr, 5*time.Second), 41, 41)
	})
}

// TestWatchFromZeroDoesNotWaitAndStartsAtCurrentRevision: a watch without a
// start revision. It opens without waiting for the initial pass or for a gap,
// and only the events above the current revision arrive, in order.
func TestWatchFromZeroDoesNotWaitAndStartsAtCurrentRevision(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := fakedb.New(t)
		db.PutRange(6, 19)
		db.PutRange(21, 40)
		db.CompactTo(5)
		db.FillFunc = func(context.Context, int64) error { return errFill }
		l, _ := startLog(t, db)

		opened := openWatch(t, l, 0)
		synctest.Wait()
		var wr server.WatchResult
		select {
		case wr = <-opened:
		default:
			t.Fatal("the watch waits while the initial pass stands on revision 20")
		}
		if wr.CurrentRevision != 40 {
			t.Errorf("the watch opened at revision %d, want 40, the current revision", wr.CurrentRevision)
		}

		db.Put(41, 42)
		wantReceived(t, receivedWithin(t, wr, 5*time.Second), 1, 0)

		db.Put(20)
		wantReceived(t, receivedWithin(t, wr, 5*time.Second), 41, 42)
	})
}
