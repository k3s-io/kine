package sqllog

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/k3s-io/kine/pkg/logstructured/fakedb"
	"github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
)

// warningsOf collects what is logged as a warning until the end of the test.
func warningsOf(t *testing.T) func() []string {
	t.Helper()
	logger := logrus.StandardLogger()
	hook := logtest.NewLocal(logger)
	t.Cleanup(func() { logger.ReplaceHooks(logrus.LevelHooks{}) })
	return func() []string {
		var messages []string
		for _, entry := range hook.AllEntries() {
			if entry.Level == logrus.WarnLevel {
				messages = append(messages, entry.Message)
			}
		}
		return messages
	}
}

// TestPollStandingOnGapIsWarnedAbout: row 10 is not visible, row 11 is, and
// Fill fails every time. The poll meets the gap 2 seconds after the start.
// Nothing is logged for the first 10 seconds it stands there; then a warning
// names the revision, the time, the error of Fill and that compaction is
// held, and comes again once a minute, not at every poll. A gap met later
// has 10 seconds of its own.
func TestPollStandingOnGapIsWarnedAbout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		warnings := warningsOf(t)
		db := fakedb.New(t)
		db.PutRange(1, 9)
		db.FillFunc = func(context.Context, int64) error { return errFill }
		_, events := startPoll(t, db)
		db.Put(11)

		wantSent(t, sentWithin(t, events, 11500*time.Millisecond))
		if got := warnings(); len(got) != 0 {
			t.Fatalf("warnings before the poll has stood 10 seconds: %q", got)
		}
		first := "POLL has stood on the missing revision 10 for 10s: no event above it is sent and compaction is held at it; last error of the fill: fill failed"
		wantSent(t, sentWithin(t, events, time.Second))
		if diff := cmp.Diff([]string{first}, warnings()); diff != "" {
			t.Fatalf("warnings after 10 seconds on the gap (-want +got):\n%s", diff)
		}
		wantSent(t, sentWithin(t, events, 59*time.Second))
		if diff := cmp.Diff([]string{first}, warnings()); diff != "" {
			t.Fatalf("warnings within a minute of the first (-want +got):\n%s", diff)
		}
		second := "POLL has stood on the missing revision 10 for 1m10s: no event above it is sent and compaction is held at it; last error of the fill: fill failed"
		wantSent(t, sentWithin(t, events, time.Second))
		if diff := cmp.Diff([]string{first, second}, warnings()); diff != "" {
			t.Fatalf("warnings a minute after the first (-want +got):\n%s", diff)
		}

		// the row appears; the next gap is met within a second of it
		db.Put(10, 13)
		wantSent(t, sentWithin(t, events, 9*time.Second), 10, 11)
		if diff := cmp.Diff([]string{first, second}, warnings()); diff != "" {
			t.Fatalf("warnings in the first 9 seconds on the next gap (-want +got):\n%s", diff)
		}
		third := "POLL has stood on the missing revision 12 for 10s: no event above it is sent and compaction is held at it; last error of the fill: fill failed"
		wantSent(t, sentWithin(t, events, 2*time.Second))
		if diff := cmp.Diff([]string{first, second, third}, warnings()); diff != "" {
			t.Fatalf("warnings after 10 seconds on the next gap (-want +got):\n%s", diff)
		}
	})
}
