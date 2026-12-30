package sqllog

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/k3s-io/kine/pkg/logstructured/fakedb"
)

// TestNoticeOfPassedRevisionMakesNoQuery: a notice of a write comes for the
// very revision the poll loop stands at, as when the tick has read the row
// before the notice of its insert. The loop has that row: it makes no query.
// A notice of the next revision makes one at once.
func TestNoticeOfPassedRevisionMakesNoQuery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := fakedb.New(t)
		db.PutRange(1, 9)
		s, events := startPoll(t, db)
		wantSent(t, sentWithin(t, events, 2500*time.Millisecond))
		db.Put(10)
		wantSent(t, sentWithin(t, events, time.Second), 10)

		queries := len(db.Queries())
		s.notify <- 10
		synctest.Wait()
		if made := len(db.Queries()) - queries; made != 0 {
			t.Errorf("%d queries after a notice of the revision the loop stands at, want none", made)
		}
		db.Put(11)
		s.notify <- 11
		synctest.Wait()
		if made := len(db.Queries()) - queries; made != 1 {
			t.Errorf("%d queries after a notice of the next revision, want 1", made)
		}
		wantSent(t, sentWithin(t, events, 0), 11)
	})
}

// TestSettledRevisionIsNeverLowered: a poll loop started anew reports the
// compact revision it starts its pass from, which is below what the loop
// before it has reached. The settled revision stays: its events were sent,
// and the compaction goes by it.
func TestSettledRevisionIsNeverLowered(t *testing.T) {
	var settled settledRevision
	settled.advance(10, true)
	settled.stop()
	settled.advance(5, false)
	if got := settled.below(20); got != 10 {
		t.Errorf("a compaction to 20 is held at %d, want 10", got)
	}
}
