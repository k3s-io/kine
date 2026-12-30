//go:build ha

package ha

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	// handOverLimit is how long after the death of a holder the next client
	// may wait for the lock: the lease of 3 seconds, the up to 2 seconds a
	// kine takes to end it, a poll of a second, and room for the machine.
	handOverLimit = 10 * time.Second
	// patience is how long a test waits for what must happen at all, on a
	// loaded machine, before it gives up. The limits of the scenarios are
	// checked apart, by the times of the journal.
	patience = time.Minute
	// measuresEnv names a file the tests append the measured times to, a
	// line of the scenario and the milliseconds each.
	measuresEnv = "KINE_HA_MEASURES"
)

// measured writes one measured time into the log of the test and into the
// file of the run.
func measured(t *testing.T, what string, took time.Duration) {
	t.Helper()
	t.Logf("%s: %s", what, took.Round(time.Millisecond))
	path := os.Getenv(measuresEnv)
	if path == "" {
		return
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	fmt.Fprintf(file, "%s\t%s\t%d\n", t.Name(), what, took.Milliseconds())
}

// holderAndWaiter brings the stand to where every scenario begins: the
// first client holds the lock through the first kine, and the second one
// has got the answer to its acquire through the second kine and waits for
// the key of the first one to go.
func holderAndWaiter(t *testing.T, s *stand, ttl int64) (first, second *attempt) {
	t.Helper()
	a, b := s.contender("a", 0), s.contender("b", 1)
	a.ttl, b.ttl = ttl, ttl
	first = a.contend(t.Context(), 0)
	s.wait(t, first, patience, acquired, acquiredDead, refused)
	second = b.contend(t.Context(), 0)
	answer := s.wait(t, second, patience, txnAnswered, refused)
	if answer.kind != txnAnswered || answer.note != "" {
		t.Fatalf("the acquire of the second client: %s %s, want an answer without an error", answer.kind, answer.note)
	}
	// the watch is open: a client cut off before that has not waited yet
	s.wait(t, second, patience, watching, refused)
	if _, holds := s.said(first, acquired); !holds {
		t.Fatal("the first client has not got the free lock")
	}
	return first, second
}

// wantHandOver checks what every scenario with one holder at a time must
// show: both clients have got an answer to their acquire, the second one
// while the first held the lock, and the second has got the lock, not
// before the first one gave it up. It returns the two moments.
func wantHandOver(t *testing.T, s *stand, first, second *attempt) (gaveUp, got time.Time) {
	t.Helper()
	var end event
	for _, k := range []kind{released, lost, killed} {
		if e, said := s.said(first, k); said {
			end = e
		}
	}
	if end.kind == "" {
		t.Fatal("the first client still holds the lock")
	}
	for _, a := range []*attempt{first, second} {
		// the last one: a client may ask again after an acquire that ran out
		// of its time
		if answer, said := s.last(a, txnAnswered); !said || answer.note != "" {
			t.Errorf("the acquire of %s: answered %v, error %q; want an answer without an error", a.who, said, answer.note)
		}
	}
	if answer, _ := s.last(second, txnAnswered); !answer.at.Before(end.at) {
		t.Errorf("the acquire of the second client was answered %s after the first one gave the lock up: it has not waited for it", answer.at.Sub(end.at))
	}
	taken := s.wait(t, second, patience, acquired, acquiredDead, refused)
	if taken.kind != acquired {
		t.Fatalf("the second client has not got the lock: %s %s", taken.kind, taken.note)
	}
	if taken.at.Before(end.at) {
		t.Errorf("the second client has got the lock %s before the first one gave it up", end.at.Sub(taken.at))
	}
	return end.at, taken.at
}

// wantUnlocked makes the attempt give the lock up and checks that it could.
func wantUnlocked(t *testing.T, s *stand, a *attempt) {
	t.Helper()
	a.release()
	if done := s.wait(t, a, patience, unlocked, lost, killed); done.kind != unlocked || done.note != "" {
		t.Errorf("%s gives the lock up: %s %s, want it unlocked without an error", a.who, done.kind, done.note)
	}
}

// killHolder kills the holder of the lock, with its kine or without, and
// checks when the waiting client of the other kine gets the lock.
func killHolder(t *testing.T, withKine bool) {
	s := newStand(t, standOptions{})
	first, second := holderAndWaiter(t, s, sessionTTL)

	ctx, cancel := context.WithTimeout(t.Context(), requestLimit)
	defer cancel()
	// the last renewal the servers have of the lease is not earlier than
	// this moment: the lease may not end before its time to live after it
	renewedAt, err := first.renewOnce(ctx)
	if err != nil {
		t.Fatalf("the last keep alive of the holder: %v", err)
	}
	first.kill()
	if withKine {
		s.kines[0].kill()
	}

	killedAt, got := wantHandOver(t, s, first, second)
	if lived := got.Sub(renewedAt); lived < sessionTTL*time.Second {
		t.Errorf("the second client has got the lock %s after the last renewal of the lease of the holder, want not earlier than %d seconds", lived, sessionTTL)
	}
	if waited := got.Sub(killedAt); waited > handOverLimit {
		t.Errorf("the second client has got the lock %s after the kill of the holder, want not later than %s", waited, handOverLimit)
	}
	measured(t, "from the kill of the holder to the lock of the next", got.Sub(killedAt))
	wantUnlocked(t, s, second)
}

// The holder of the lock and its kine are killed: the client that waits at
// the other kine gets the lock when that kine has ended the lease, not
// earlier than its time to live and not later than 10 seconds.
func TestKillHolderKine(t *testing.T) {
	killHolder(t, true)
}

// Only the holder is killed: its own kine ends the lease at its time to
// live, and the client of the other kine gets the lock.
func TestKillHolderOnly(t *testing.T) {
	killHolder(t, false)
}

// cutBoth breaks the way of both kine to the database for the time given
// and returns when the cut began and when the way was back.
func cutBoth(t *testing.T, s *stand, cut func(input, testing.TB), length time.Duration) (cutAt, backAt time.Time) {
	t.Helper()
	cutAt = time.Now()
	for _, in := range s.inputs {
		cut(in, t)
	}
	time.Sleep(time.Until(cutAt.Add(length)))
	for _, in := range s.inputs {
		in.restore(t)
	}
	return cutAt, time.Now()
}

// cutShorterThanLease: the database is away from both kine for 2 seconds,
// less than what is left of the leases. Nobody loses anything, also not
// when the database is back and the servers look at their timers: the
// holder holds, the waiting client waits, and the lock goes over when the
// holder gives it up.
//
// The leases are of 6 seconds here, not of 3. A stock client renews its
// lease every third of the time to live, half a second late at most, so a
// lease of 3 seconds is up to 1.5 seconds old when the cut begins, and a
// cut of 2 seconds may end it by the plain count of time. With 6 seconds
// the oldest lease is 2.5 seconds old and has 1.5 seconds to spare.
func cutShorterThanLease(t *testing.T, cut func(input, testing.TB)) {
	const (
		ttl    = 6
		length = 2 * time.Second
		// calm is how long after the return nothing may happen: the time
		// to live, the ticks of the other kine, a poll, and some more
		calm = (ttl + 3 + 1 + 2) * time.Second
	)
	s := newStand(t, standOptions{})
	first, second := holderAndWaiter(t, s, ttl)

	cutBoth(t, s, cut, length)
	if e, came := s.waitFor(first, calm, lost); came {
		t.Fatalf("the holder has lost the lock over a cut of %s with leases of %d seconds: %s", length, ttl, e.note)
	}
	if e, came := s.waitFor(second, 0, acquired, acquiredDead, refused); came {
		t.Fatalf("the waiting client has stopped waiting while the holder holds: %s %s", e.kind, e.note)
	}

	wantUnlocked(t, s, first)
	gaveUp, got := wantHandOver(t, s, first, second)
	measured(t, "from the release after a short cut to the lock of the next", got.Sub(gaveUp))
	wantUnlocked(t, s, second)
}

// comeBack makes the client come for the lock, again when it is refused,
// until it has held the lock and given it up, and returns when it got it.
func comeBack(ctx context.Context, s *stand, c *contender) (time.Time, error) {
	for ctx.Err() == nil {
		a := c.contend(ctx, 200*time.Millisecond)
		got, came := s.waitFor(a, patience, acquired, acquiredDead, refused, killed)
		if !came {
			return time.Time{}, fmt.Errorf("%s has got no answer in %s", a.who, patience)
		}
		if got.kind != acquired {
			<-a.finished
			continue
		}
		done, came := s.waitFor(a, patience, unlocked, lost, killed)
		if !came || done.kind != unlocked || done.note != "" {
			return time.Time{}, fmt.Errorf("%s gives the lock up: %s %s, want it unlocked without an error", a.who, done.kind, done.note)
		}
		return got.at, nil
	}
	return time.Time{}, fmt.Errorf("%s has not got the lock in %s", c.name, patience)
}

// cutLongerThanLease: the database is away from both kine for 8 seconds,
// and the leases of 3 seconds end meanwhile. The holder sees its lease end
// while the database is away. When it is back the servers end the leases
// or find them renewed by what was sent before the cut ended; whatever
// they do, no two clients hold the lock at once, and both clients, coming
// again with new sessions, get the lock one after the other.
func cutLongerThanLease(t *testing.T, cut func(input, testing.TB)) {
	const length = 8 * time.Second
	s := newStand(t, standOptions{})
	first, second := holderAndWaiter(t, s, sessionTTL)

	type result struct {
		at  time.Time
		err error
	}
	lostAt := make(chan result, 1)
	go func() {
		e, came := s.waitFor(first, patience, lost)
		if !came {
			lostAt <- result{err: fmt.Errorf("the holder has not seen its lease end in %s", patience)}
			return
		}
		lostAt <- result{at: e.at}
	}()
	cutAt, backAt := cutBoth(t, s, cut, length)
	lostFirst := <-lostAt
	if lostFirst.err != nil {
		t.Fatal(lostFirst.err)
	}
	if !lostFirst.at.Before(backAt) {
		t.Errorf("the holder has seen its lease end %s after the cut began, want it before the database was back, %s after", lostFirst.at.Sub(cutAt), backAt.Sub(cutAt))
	}
	measured(t, "from the cut to the end of the session of the holder", lostFirst.at.Sub(cutAt))

	ctx, cancel := context.WithTimeout(t.Context(), patience)
	defer cancel()
	again := make(chan result, 2)
	for _, c := range []*contender{first.c, second.c} {
		go func() {
			at, err := comeBack(ctx, s, c)
			again <- result{at: at, err: err}
		}()
	}
	waiter := s.wait(t, second, patience, acquired, acquiredDead, refused)
	t.Logf("the client that waited over the cut: %s %s, %s after the return of the database", waiter.kind, waiter.note, waiter.at.Sub(backAt).Round(time.Millisecond))
	if waiter.kind == acquired {
		t.Errorf("the waiting client has got the lock on a session that was not renewed for %s", length)
	}
	for range 2 {
		came := <-again
		if came.err != nil {
			t.Fatal(came.err)
		}
		measured(t, "from the return of the database to the lock of a new session", came.at.Sub(backAt))
	}
}

// The database is away from both kine: for a time shorter than the leases
// and for a longer one; as a network that went silent and lost what was
// sent, as a network that delivers what was sent when it is back, and as a
// database that refuses connections.
func TestCutDatabaseForAll(t *testing.T) {
	ways := []struct {
		name string
		cut  func(input, testing.TB)
	}{
		{"stalled", input.stall},
		{"held", input.hold},
		{"refused", input.refuse},
	}
	for _, way := range ways {
		t.Run(way.name+"/2s", func(t *testing.T) { cutShorterThanLease(t, way.cut) })
		t.Run(way.name+"/8s", func(t *testing.T) { cutLongerThanLease(t, way.cut) })
	}
}

// longRunEnv shortens TestTwoContendersLongRun while the stand is worked
// on: a duration like 20s.
const longRunEnv = "KINE_HA_LONG"

// Four clients, two at each kine, take the lock in turns for two minutes,
// and every few seconds one of them is killed, in turns one at random and
// the one that has just got the lock: the journal never has two holders, every client has held
// the lock, and some were killed with the lock in their hands.
func TestTwoContendersLongRun(t *testing.T) {
	duration, wantHolds := 2*time.Minute, 3
	if short := os.Getenv(longRunEnv); short != "" {
		var err error
		if duration, err = time.ParseDuration(short); err != nil {
			t.Fatalf("%s: %v", longRunEnv, err)
		}
		wantHolds = 1
	}
	s := newStand(t, standOptions{})
	seed := uint64(time.Now().UnixNano())
	t.Logf("seed %d", seed)
	ctx, cancel := context.WithTimeout(t.Context(), duration)
	defer cancel()

	contenders := []*contender{s.contender("a", 0), s.contender("b", 1), s.contender("c", 0), s.contender("d", 1)}
	var clients sync.WaitGroup
	for i, c := range contenders {
		random := rand.New(rand.NewPCG(seed, uint64(i)))
		clients.Go(func() {
			for ctx.Err() == nil {
				a := c.contend(ctx, time.Duration(20+random.IntN(180))*time.Millisecond)
				<-a.finished
				if _, held := s.said(a, acquired); !held {
					// refused or killed in the line: not at once again
					sleep(ctx, 100*time.Millisecond)
				}
			}
		})
	}
	// every second kill goes to the client that takes the lock next: the
	// lock is in somebody's hands for a small part of the time only, and a
	// kill at random seldom finds a holder
	random := rand.New(rand.NewPCG(seed, uint64(len(contenders))))
	for kills := 0; sleep(ctx, time.Duration(1000+random.IntN(3000))*time.Millisecond); kills++ {
		if kills%2 == 1 {
			if holder := s.nextHolder(ctx); holder != nil {
				holder.kill()
			}
			continue
		}
		c := contenders[random.IntN(len(contenders))]
		c.mu.Lock()
		current := c.current
		c.mu.Unlock()
		current.kill()
	}
	clients.Wait()

	events, _ := s.journal.read()
	holds := map[string]int{}
	held := map[string]bool{}
	for _, h := range holdsOf(events) {
		name, _, _ := strings.Cut(h.who, "#")
		holds[name]++
		held[h.who] = true
	}
	killedHolders := 0
	for _, e := range events {
		// an attempt says killed only when it has not ended by itself: with
		// the lock in its hands, when it has ever had it
		if e.kind == killed && e.note == "" && held[e.who] {
			killedHolders++
		}
	}
	t.Logf("holds by client: %v; killed with the lock: %d", holds, killedHolders)
	for _, c := range contenders {
		if holds[c.name] < wantHolds {
			t.Errorf("client %s has held the lock %d times in %s, want %d at least", c.name, holds[c.name], duration, wantHolds)
		}
	}
	if killedHolders == 0 {
		t.Errorf("no client was killed with the lock in %s: the run has shown nothing about a dead holder", duration)
	}
}

// sleep waits for the time given and tells whether the context is still
// not done.
func sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

// The row of the lock key that the first kine inserts commits 2 seconds
// late: a trigger holds it when it is inserted, with its number, and not
// committed. A row held before it is inserted shows nothing: the other
// kine takes the missing number for a row of its own. Meanwhile a
// client of the second kine comes for the lock, and its key gets a higher
// number and commits at once. The second kine may not tell its client that
// it has the lock: the row with the lower number is still to come. The
// first client gets the lock, the second one after it.
//
// A kine that answers the acquire without waiting for the rows below it
// gives the lock to both: this is the test that shows the stand sees two
// holders.
func TestLateCommitDoesNotGrantTwice(t *testing.T) {
	const (
		late = 2 * time.Second
		ttl  = 60
	)
	s := newStand(t, standOptions{})
	db, err := sql.Open("pgx", s.database)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	hold := fmt.Sprintf(`CREATE FUNCTION ha_late() RETURNS trigger AS $$
		BEGIN
			IF current_setting('application_name') = '%s' AND NEW.name LIKE '%s/%%' AND NEW.deleted = 0 THEN
				PERFORM pg_sleep(%d);
			END IF;
			RETURN NEW;
		END $$ LANGUAGE plpgsql`, kineName(0), lockName, late/time.Second)
	for _, statement := range []string{hold, "CREATE TRIGGER ha_late AFTER INSERT ON kine FOR EACH ROW EXECUTE FUNCTION ha_late()"} {
		if _, err := db.ExecContext(t.Context(), statement); err != nil {
			t.Fatal(err)
		}
	}

	a, b := s.contender("a", 0), s.contender("b", 1)
	a.ttl, b.ttl = ttl, ttl
	first := a.contend(t.Context(), 0)
	sent := s.wait(t, first, patience, txnSent, refused)
	err = eventually(patience, func(ctx context.Context) error {
		var held int
		if err := db.QueryRowContext(ctx, "SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'PgSleep'").Scan(&held); err != nil {
			return err
		}
		if held == 0 {
			return errors.New("no insert is held by the trigger")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("the insert of the first kine: %v", err)
	}
	second := b.contend(t.Context(), 0)

	answered := s.wait(t, first, patience, txnAnswered, refused)
	if took := answered.at.Sub(sent.at); answered.kind != txnAnswered || took < late {
		t.Fatalf("the acquire of the first client: %s %s after %s, want an answer not earlier than %s: the trigger has not held its row", answered.kind, answered.note, took, late)
	}
	s.wait(t, second, patience, watching, acquired, acquiredDead, refused)
	if taken := s.wait(t, first, patience, acquired, acquiredDead, refused); taken.kind != acquired {
		t.Fatalf("the first client, whose key has the lower revision, has not got the lock: %s %s", taken.kind, taken.note)
	}
	wantUnlocked(t, s, first)
	gaveUp, got := wantHandOver(t, s, first, second)
	measured(t, "from the release to the lock of the next", got.Sub(gaveUp))
	wantUnlocked(t, s, second)
}
