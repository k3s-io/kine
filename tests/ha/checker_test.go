package ha

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
)

// hold is the time one attempt of a client took the lock for its own.
type hold struct {
	who      string
	from, to time.Time
	// ended is false while the client has not said that the hold is over.
	ended bool
	rev   int64
}

// holdsOf returns the holds of the journal by their beginning.
func holdsOf(events []event) []hold {
	var holds []hold
	open := map[string]int{}
	for _, e := range events {
		if e.kind == acquired {
			open[e.who] = len(holds)
			holds = append(holds, hold{who: e.who, from: e.at, rev: e.rev})
			continue
		}
		if i, held := open[e.who]; held && e.kind.endsHold() {
			holds[i].to, holds[i].ended = e.at, true
			delete(open, e.who)
		}
	}
	slices.SortStableFunc(holds, func(a, b hold) int { return a.from.Compare(b.from) })
	return holds
}

// until says for a message when the hold ended.
func (h hold) until(start time.Time) string {
	if !h.ended {
		return "and has not given it up"
	}
	return fmt.Sprintf("to +%s", h.to.Sub(start))
}

// check returns what is wrong in the journal; nothing when the lock never
// had more than one holder. Two things are wrong: a hold that begins before
// an earlier one has ended, and a holder whose revision of the lock is not
// above the revision of the holder before it, since the revision is what a
// holder shows to others as its place in the line.
func check(events []event) []string {
	holds := holdsOf(events)
	if len(holds) == 0 {
		return nil
	}
	start := holds[0].from
	var wrong []string
	// last is the hold that ends the latest of those that began earlier
	last := holds[0]
	for i, h := range holds[1:] {
		if !last.ended || h.from.Before(last.to) {
			wrong = append(wrong, fmt.Sprintf("%s held the lock from +%s while %s held it from +%s %s",
				h.who, h.from.Sub(start), last.who, last.from.Sub(start), last.until(start)))
		}
		if before := holds[i]; h.rev <= before.rev {
			wrong = append(wrong, fmt.Sprintf("%s took the lock at +%s with the revision %d, not above the revision %d of %s before it",
				h.who, h.from.Sub(start), h.rev, before.rev, before.who))
		}
		if last.ended && (!h.ended || h.to.After(last.to)) {
			last = h
		}
	}
	return wrong
}

// at is a moment of a made-up journal, in milliseconds from its start.
func at(ms int) time.Time {
	return time.Unix(1000, 0).Add(time.Duration(ms) * time.Millisecond)
}

func TestChecker(t *testing.T) {
	tests := []struct {
		name    string
		journal []event
		want    []string
	}{
		{name: "an empty journal"},
		{
			name: "one after another",
			journal: []event{
				{at: at(0), who: "a#1", kind: acquired, rev: 5},
				{at: at(100), who: "a#1", kind: released},
				{at: at(100), who: "b#1", kind: acquired, rev: 7},
				{at: at(200), who: "b#1", kind: released},
			},
		},
		{
			name: "two holders for 50 ms",
			journal: []event{
				{at: at(0), who: "a#1", kind: acquired, rev: 5},
				{at: at(100), who: "b#1", kind: acquired, rev: 7},
				{at: at(150), who: "a#1", kind: released},
				{at: at(300), who: "b#1", kind: released},
			},
			want: []string{"b#1 held the lock from +100ms while a#1 held it from +0s to +150ms"},
		},
		{
			name: "the first never gave the lock up",
			journal: []event{
				{at: at(0), who: "a#1", kind: acquired, rev: 5},
				{at: at(100), who: "b#1", kind: acquired, rev: 7},
				{at: at(300), who: "b#1", kind: released},
			},
			want: []string{"b#1 held the lock from +100ms while a#1 held it from +0s and has not given it up"},
		},
		{
			name: "a lost and a killed holder have given the lock up",
			journal: []event{
				{at: at(0), who: "a#1", kind: acquired, rev: 5},
				{at: at(100), who: "a#1", kind: lost},
				{at: at(110), who: "b#1", kind: acquired, rev: 7},
				{at: at(200), who: "b#1", kind: killed},
				{at: at(210), who: "a#2", kind: acquired, rev: 9},
			},
		},
		{
			name: "what follows the end of a hold does not move it",
			journal: []event{
				{at: at(0), who: "a#1", kind: acquired, rev: 5},
				{at: at(100), who: "a#1", kind: released},
				{at: at(120), who: "b#1", kind: acquired, rev: 7},
				{at: at(150), who: "a#1", kind: killed},
				{at: at(200), who: "b#1", kind: released},
			},
		},
		{
			name: "a short hold inside a long one, and one more after the short",
			journal: []event{
				{at: at(0), who: "a#1", kind: acquired, rev: 5},
				{at: at(100), who: "b#1", kind: acquired, rev: 7},
				{at: at(150), who: "b#1", kind: released},
				{at: at(200), who: "c#1", kind: acquired, rev: 9},
				{at: at(250), who: "c#1", kind: released},
				{at: at(300), who: "a#1", kind: released},
			},
			want: []string{
				"b#1 held the lock from +100ms while a#1 held it from +0s to +300ms",
				"c#1 held the lock from +200ms while a#1 held it from +0s to +300ms",
			},
		},
		{
			name: "the holds are taken by their time, not by their place in the journal",
			journal: []event{
				{at: at(100), who: "b#1", kind: acquired, rev: 7},
				{at: at(0), who: "a#1", kind: acquired, rev: 5},
				{at: at(150), who: "a#1", kind: released},
				{at: at(300), who: "b#1", kind: released},
			},
			want: []string{"b#1 held the lock from +100ms while a#1 held it from +0s to +150ms"},
		},
		{
			name: "a lock that came back on a dead session is not a hold",
			journal: []event{
				{at: at(0), who: "a#1", kind: acquired, rev: 5},
				{at: at(100), who: "b#1", kind: acquiredDead, rev: 7},
				{at: at(150), who: "a#1", kind: released},
			},
		},
		{
			name: "the later holder has the revision of the earlier one",
			journal: []event{
				{at: at(0), who: "a#1", kind: acquired, rev: 7},
				{at: at(100), who: "a#1", kind: released},
				{at: at(110), who: "b#1", kind: acquired, rev: 7},
				{at: at(200), who: "b#1", kind: released},
				{at: at(210), who: "c#1", kind: acquired, rev: 6},
			},
			want: []string{
				"b#1 took the lock at +110ms with the revision 7, not above the revision 7 of a#1 before it",
				"c#1 took the lock at +210ms with the revision 6, not above the revision 7 of b#1 before it",
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if diff := cmp.Diff(test.want, check(test.journal)); diff != "" {
				t.Errorf("check of the journal, -want +got:\n%s", diff)
			}
		})
	}
}
