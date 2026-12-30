package logstructured

import (
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/k3s-io/kine/pkg/logstructured/fakedb"
	"github.com/k3s-io/kine/pkg/server"
)

// TestStoredRevisionSeesRowsOfOtherLog: two logs on one database. A row is
// appended through the first one; the second one has not polled since. Its
// current revision is still the one it remembers, and that costs no query;
// its stored revision is the one of the new row, and the wait for it ends
// without a tick of the poll interval, with the settled revision there.
func TestStoredRevisionSeesRowsOfOtherLog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const there = 20
		db := fakedb.New(t)
		db.PutRange(1, there)
		_, first := startLog(t, db)
		second, _ := startLog(t, db)
		time.Sleep(5 * time.Second)
		synctest.Wait()

		var asked atomic.Int32
		db.AnswerCurrentRevision(func(highest int64) int64 {
			asked.Add(1)
			return highest
		})
		start := time.Now()
		written, err := first.Append(t.Context(), &server.Event{Create: true, KV: &server.KeyValue{Key: fakedb.Key(there + 1)}})
		if err != nil || written != there+1 {
			t.Fatalf("append through the first log: revision %d, %v; want %d", written, err, there+1)
		}

		if rev, err := second.CurrentRevision(t.Context()); err != nil || rev != there {
			t.Errorf("the second log remembers the revision %d, %v; want %d", rev, err, there)
		}
		if asked.Load() != 0 {
			t.Errorf("the current revision has cost %d queries of the database, want none", asked.Load())
		}
		stored, err := second.StoredRevision(t.Context())
		if err != nil || stored != written {
			t.Fatalf("the stored revision of the second log is %d, %v; want %d", stored, err, written)
		}
		if asked.Load() != 1 {
			t.Errorf("the stored revision has cost %d queries of the database, want 1", asked.Load())
		}
		if err := second.WaitSettled(t.Context(), stored); err != nil {
			t.Fatal(err)
		}
		if settled, err := second.SettledRevision(t.Context()); err != nil || settled != written {
			t.Errorf("the settled revision of the second log is %d, %v; want %d", settled, err, written)
		}
		if waited := time.Since(start); waited != 0 {
			t.Errorf("the wait took %s, want none: the poll loop is told of the revision", waited)
		}
	})
}

// TestStoredRevisionAboveCompactionOfOtherServer: the other server has
// written rows and compacted the log above the place this one has settled
// at. The stored revision is above the compact revision, and the settled
// revision gets there: a read at it is not one of a compacted revision.
func TestStoredRevisionAboveCompactionOfOtherServer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const there, last, compacted = 20, 30, 28
		db := fakedb.New(t)
		db.PutRange(1, there)
		l, _ := startLog(t, db)
		time.Sleep(5 * time.Second)
		synctest.Wait()

		db.PutRange(there+1, last)
		db.CompactTo(compacted, revisionsBetween(there+1, compacted-1)...)
		start := time.Now()
		stored, err := l.StoredRevision(t.Context())
		if err != nil || stored != last {
			t.Fatalf("the stored revision is %d, %v; want %d", stored, err, last)
		}
		if err := l.WaitSettled(t.Context(), stored); err != nil {
			t.Fatal(err)
		}
		if settled, err := l.SettledRevision(t.Context()); err != nil || settled != last {
			t.Errorf("the settled revision is %d, %v; want %d, above the compact revision %d", settled, err, last, compacted)
		}
		if waited := time.Since(start); waited != 0 {
			t.Errorf("the wait took %s, want none", waited)
		}
	})
}

func revisionsBetween(first, last int64) []int64 {
	var revisions []int64
	for rev := first; rev <= last; rev++ {
		revisions = append(revisions, rev)
	}
	return revisions
}
