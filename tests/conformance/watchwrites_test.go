package conformance

import (
	"fmt"
	"slices"
	"testing"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// writesDuringWatchOpen writes keys one after another through the writer,
// and opens a watch of them through the watcher, from the revision of the
// first write, after every 25th write: the next writes are made while the
// watch is being opened. Every watch has to bring every write from the
// first one to the last exactly once and in order, whether it was made
// before the watch was asked for, while it was opened, or after.
func writesDuringWatchOpen(t testing.TB, writer, watcher *clientv3.Client) {
	t.Helper()
	const (
		prefix    = "/conformance/stream/"
		writes    = 200
		openEvery = 25
	)
	var (
		written []int64
		watches []*watchEvents
	)
	for i := range writes {
		written = append(written, put(t, writer, fmt.Sprintf("%s%03d", prefix, i), "value"))
		if i%openEvery == 0 {
			watch := watcher.Watch(requestContext(t), prefix, clientv3.WithPrefix(), clientv3.WithRev(written[0]))
			watches = append(watches, &watchEvents{watch: watch})
		}
	}

	for i, events := range watches {
		var got []int64
		// as many events as writes: one that comes twice shows as a revision
		// out of its place, one that is lost as the next one in its place
		for range written {
			got = append(got, events.next(t, requestTimeout).Kv.ModRevision)
		}
		if !slices.Equal(got, written) {
			t.Errorf("watch %d, opened after %d writes, has got the revisions %v, want %v", i, i*openEvery+1, got, written)
		}
	}
}

// Keys are written while watches with a start revision are opened on the
// same server: none of the watches loses an event or gets one twice.
func TestWatchFromRevisionOpenedDuringWrites(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		writesDuringWatchOpen(t, c, c)
	})
}

// The same with two kine on one database: the keys are written through the
// first kine and watched through the second, which learns of the rows only
// by its poll of the database.
func TestWatchFromRevisionOpenedDuringWritesElsewhere(t *testing.T) {
	first, second, _ := twoKine(t)
	writesDuringWatchOpen(t, first, second)
}
