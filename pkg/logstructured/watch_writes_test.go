package logstructured

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/k3s-io/kine/pkg/logstructured/fakedb"
	"github.com/k3s-io/kine/pkg/server"
)

// TestWatchFromRevisionOpenedDuringWrites: rows are written all the time, a
// row every 70 ms, while watches with a start revision are opened one after
// another, each at another moment between two polls; a read of the log
// takes 300 ms, so rows are committed during the catch-up of every watch
// and the poll loop moves on during some. Every watch gets every event from
// its start revision exactly once and in order: none is lost between the
// catch-up and the stream, and none comes by both.
func TestWatchFromRevisionOpenedDuringWrites(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			there    = 20
			last     = 120
			from     = 15
			watches  = 12
			every    = 70 * time.Millisecond
			stagger  = 330 * time.Millisecond
			settling = 5 * time.Second
		)
		db := fakedb.New(t)
		db.PutRange(1, there)
		db.QueryDelay = 300 * time.Millisecond
		l, _ := startLog(t, db)
		time.Sleep(settling)

		written := make(chan struct{})
		go func() {
			defer close(written)
			for revision := int64(there + 1); revision <= last; revision++ {
				db.Put(revision)
				time.Sleep(every)
			}
		}()
		var opened []<-chan server.WatchResult
		for range watches {
			opened = append(opened, openWatch(t, l, from))
			time.Sleep(stagger)
		}
		<-written
		time.Sleep(settling)
		synctest.Wait()

		for i, opening := range opened {
			var wr server.WatchResult
			select {
			case wr = <-opening:
			default:
				t.Fatalf("watch %d has not opened", i)
			}
			if wr.CurrentRevision < there || wr.CurrentRevision > last {
				t.Errorf("watch %d opened at revision %d, want one from %d to %d", i, wr.CurrentRevision, there, last)
			}
			wantReceived(t, receivedWithin(t, wr, 0), from, last)
		}
	})
}
