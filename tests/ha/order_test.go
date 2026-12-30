//go:build ha

package ha

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// The scenarios that come closest to two holders: the two kine see the rows
// of the database at different times, and each has to answer its client by
// what is in the database, not by what it has seen of it so far.

const (
	// longTTL is the time to live of the sessions where a request takes
	// many seconds: several times the whole delay, so that a lease does not
	// end by the plain count of time and leave the test green with nothing
	// shown.
	longTTL = 60
	// slowPatience is how long a test waits for what goes through a way
	// with a delay of seconds on every answer of the database.
	slowPatience = 4 * time.Minute
	// calm is how long a waiting client is watched for a lock it may not
	// get while another holds it.
	calm = 3 * time.Second
)

// wantReady waits until the attempt has its session and stands at the
// gate, and its lease was renewed once: the stock client gives the first
// answer to its keep alive 6 seconds, the time of a dial and a second, and
// takes the lease for ended without it, whatever its time to live is.
func wantReady(t *testing.T, s *stand, a *attempt) {
	t.Helper()
	if e := s.wait(t, a, patience, ready, refused, killed); e.kind != ready {
		t.Fatalf("%s has no session: %s %s", a.who, e.kind, e.note)
	}
	s.wait(t, a, patience, renewed)
}

// wantAnswered waits for the answer to the last acquire of the attempt and
// returns how long it took; the answer may not be an error.
func wantAnswered(t *testing.T, s *stand, a *attempt, limit time.Duration) time.Duration {
	t.Helper()
	s.wait(t, a, limit, txnAnswered, refused, killed)
	sent, _ := s.last(a, txnSent)
	answer, answered := s.last(a, txnAnswered)
	if !answered || answer.note != "" || answer.at.Before(sent.at) {
		events, _ := s.journal.read()
		t.Fatalf("the acquire of %s: answered %v, error %q, want an answer without an error; the journal:\n%s", a.who, answered, answer.note, printed(events))
	}
	return answer.at.Sub(sent.at)
}

// wantWaiting checks that the attempt, whose acquire was answered, waits
// for the lock and does not get it while the holder holds: it has opened
// its watch, and for the time of the calm nothing more comes from it.
func wantWaiting(t *testing.T, s *stand, waiter, holder *attempt, limit time.Duration) {
	t.Helper()
	if e := s.wait(t, waiter, limit, watching, acquired, acquiredDead, refused, killed); e.kind != watching {
		t.Fatalf("%s: %s %s, want it to wait for the lock %s holds", waiter.who, e.kind, e.note, holder.who)
	}
	if e, came := s.waitFor(waiter, calm, acquired, acquiredDead, refused); came {
		t.Fatalf("%s has stopped waiting while %s holds the lock: %s %s", waiter.who, holder.who, e.kind, e.note)
	}
	if e, came := s.waitFor(holder, 0, lost, released, killed); came {
		t.Fatalf("the holder %s: %s %s, want it to hold the lock", holder.who, e.kind, e.note)
	}
}

// oneOfTwo waits for what became of two attempts that asked for the free
// lock at once: one has it, the other waits. It returns them in that order.
func oneOfTwo(t *testing.T, s *stand, first, second *attempt, limit time.Duration) (holder, waiter *attempt) {
	t.Helper()
	became := map[*attempt]kind{}
	for _, a := range []*attempt{first, second} {
		became[a] = s.wait(t, a, limit, watching, acquired, acquiredDead, refused, killed).kind
	}
	switch {
	case became[first] == acquired && became[second] == watching:
		return first, second
	case became[first] == watching && became[second] == acquired:
		return second, first
	}
	events, _ := s.journal.read()
	t.Fatalf("%s: %s, %s: %s; want one of them to hold the lock and the other to wait; the journal:\n%s", first.who, became[first], second.who, became[second], printed(events))
	return nil, nil
}

// Every answer of the database takes 1.5 seconds to the first kine and half
// a second to the second, and two clients, one at each, ask for the free
// lock at the same moment. The sessions are made before the delays, with
// leases of 60 seconds. One client gets the lock, the other waits and gets
// it when the first has given it up.
//
// An acquire takes about ten round trips and a renewal several: the delay has
// to stay far below the time to live, or no lease lives long enough to be
// held. With 6 seconds an answer the acquire took a minute, and the client
// saw its lease end first; there was one holder at most then too.
//
// A delay on the way does not hold a row in the database: PostgreSQL
// commits the insert when it has it, whenever the answer arrives. What
// this scenario shows is whether the servers and the leases live with such
// a way at all; the order of late rows is in the scenario below.
func TestUnequalNetworkLatencyDoesNotGrantTwice(t *testing.T) {
	delays := [2]time.Duration{1500 * time.Millisecond, 500 * time.Millisecond}
	s := newStand(t, standOptions{})
	gate := make(chan struct{})
	a, b := s.contender("a", 0), s.contender("b", 1)
	a.ttl, b.ttl, a.gate, b.gate = longTTL, longTTL, gate, gate
	attempts := [2]*attempt{a.contend(t.Context(), 0), b.contend(t.Context(), 0)}
	for _, attempt := range attempts {
		wantReady(t, s, attempt)
	}
	for i, delay := range delays {
		s.inputs[i].delay(t, delay)
	}
	close(gate)

	for i, attempt := range attempts {
		took := wantAnswered(t, s, attempt, slowPatience)
		if took < delays[i] {
			t.Errorf("the acquire of %s was answered in %s, want not less than the delay of its kine, %s: the delay was not there", attempt.who, took, delays[i])
		}
		measured(t, fmt.Sprintf("the answer to the acquire through a way with a delay of %s", delays[i]), took)
	}
	holder, waiter := oneOfTwo(t, s, attempts[0], attempts[1], slowPatience)
	wantWaiting(t, s, waiter, holder, slowPatience)

	for _, in := range s.inputs {
		in.restore(t)
	}
	wantUnlocked(t, s, holder)
	gaveUp, got := wantHandOver(t, s, holder, waiter)
	measured(t, "from the release to the lock of the next", got.Sub(gaveUp))
	wantUnlocked(t, s, waiter)
}

// slowCommits makes the database hold the row of a key of the lock when it
// is inserted, numbered and not committed: for the time given to each kine.
// This is what a slow way to the database comes to when the row has its
// number before the delay, as with a commit that waits for a replica.
func slowCommits(t *testing.T, s *stand, delays [2]time.Duration) *sql.DB {
	t.Helper()
	db, err := sql.Open("pgx", s.database)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	slow := fmt.Sprintf(`CREATE FUNCTION ha_slow() RETURNS trigger AS $$
		BEGIN
			IF NEW.name LIKE '%s/%%' AND NEW.deleted = 0 THEN
				IF current_setting('application_name') = '%s' THEN
					PERFORM pg_sleep(%d);
				ELSIF current_setting('application_name') = '%s' THEN
					PERFORM pg_sleep(%d);
				END IF;
			END IF;
			RETURN NEW;
		END $$ LANGUAGE plpgsql`, lockName, kineName(0), delays[0]/time.Second, kineName(1), delays[1]/time.Second)
	for _, statement := range []string{slow, "CREATE TRIGGER ha_slow AFTER INSERT ON kine FOR EACH ROW EXECUTE FUNCTION ha_slow()"} {
		if _, err := db.ExecContext(t.Context(), statement); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

// The rows of the first kine take 6 seconds to commit and the rows of the
// second one 2 seconds, each with its number taken when the delay begins.
// Two clients with sessions of 60 seconds ask for the free lock, the one
// of the slow kine a moment earlier: its key has the lower number and is
// in the database 4 seconds after the key of the other. The fast kine may
// not answer its client before it knows the row below: the client of the
// slow kine gets the lock, the other waits and gets it after the release.
//
// A kine that answers without waiting for the rows below gives the lock to
// both.
func TestUnequalLatencyDoesNotGrantTwice(t *testing.T) {
	delays := [2]time.Duration{6 * time.Second, 2 * time.Second}
	s := newStand(t, standOptions{})
	db := slowCommits(t, s, delays)
	gates := [2]chan struct{}{make(chan struct{}), make(chan struct{})}
	var attempts [2]*attempt
	for i, name := range []string{"a", "b"} {
		c := s.contender(name, i)
		c.ttl, c.gate = longTTL, gates[i]
		attempts[i] = c.contend(t.Context(), 0)
		wantReady(t, s, attempts[i])
	}
	close(gates[0])
	sent := s.wait(t, attempts[0], patience, txnSent, refused)
	err := eventually(patience, func(ctx context.Context) error {
		var held int
		if err := db.QueryRowContext(ctx, "SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'PgSleep'").Scan(&held); err != nil {
			return err
		}
		if held == 0 {
			return errors.New("no insert is held")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("the insert of the slow kine: %v", err)
	}
	close(gates[1])

	for i, attempt := range attempts {
		took := wantAnswered(t, s, attempt, patience)
		if took < delays[i] {
			t.Errorf("the acquire of %s was answered in %s, want not less than the delay of its kine, %s: the delay was not there", attempt.who, took, delays[i])
		}
		measured(t, fmt.Sprintf("the answer to the acquire through a kine whose rows commit %s late", delays[i]), took)
	}
	if answer, _ := s.last(attempts[1], txnAnswered); answer.at.Sub(sent.at) < delays[0] {
		t.Errorf("the fast kine has answered its client %s after the slow one got its acquire, want not earlier than the %s the row below took to commit", answer.at.Sub(sent.at), delays[0])
	}
	if e := s.wait(t, attempts[0], patience, acquired, acquiredDead, refused); e.kind != acquired {
		t.Fatalf("the client of the slow kine, whose key has the lower revision, has not got the lock: %s %s", e.kind, e.note)
	}
	wantWaiting(t, s, attempts[1], attempts[0], patience)

	wantUnlocked(t, s, attempts[0])
	gaveUp, got := wantHandOver(t, s, attempts[0], attempts[1])
	measured(t, "from the release to the lock of the next", got.Sub(gaveUp))
	wantUnlocked(t, s, attempts[1])
}

// The second kine is stopped by SIGSTOP. While it stands, a client of the
// first kine takes the free lock, and a client of the second one, whose
// session was made before, sends its acquire to the stopped kine. After 3
// seconds the kine goes on from where it was, with what it remembers of the
// database from before the stop: it writes the key of its client and may
// not tell it that the lock is free. The client waits and gets the lock
// when the first has given it up.
func TestPausedKineDoesNotGrantTwice(t *testing.T) {
	const pause = 3 * time.Second
	s := newStand(t, standOptions{})
	gate := make(chan struct{})
	b := s.contender("b", 1)
	b.ttl, b.gate = longTTL, gate
	second := b.contend(t.Context(), 0)
	wantReady(t, s, second)

	s.kines[1].pause()
	defer s.kines[1].resume()
	a := s.contender("a", 0)
	a.ttl = longTTL
	first := a.contend(t.Context(), 0)
	if e := s.wait(t, first, patience, acquired, acquiredDead, refused); e.kind != acquired {
		t.Fatalf("the client of the kine that runs has not got the free lock: %s %s", e.kind, e.note)
	}
	close(gate)
	sent := s.wait(t, second, patience, txnSent, refused)
	time.Sleep(pause)
	if e, came := s.waitFor(second, 0, txnAnswered, refused); came {
		t.Fatalf("the stopped kine has answered: %s %s", e.kind, e.note)
	}
	s.kines[1].resume()

	took := wantAnswered(t, s, second, patience)
	if took < pause {
		t.Fatalf("the acquire of %s was answered %s after it was sent at %s, want not earlier than the %s of the stop", second.who, took, sent.at.Format(time.TimeOnly), pause)
	}
	measured(t, "the answer to the acquire sent to a stopped kine, from its going on", took-pause)
	wantWaiting(t, s, second, first, patience)

	wantUnlocked(t, s, first)
	gaveUp, got := wantHandOver(t, s, first, second)
	measured(t, "from the release to the lock of the next", got.Sub(gaveUp))
	wantUnlocked(t, s, second)
}

// A client that knows both kine may have its key written through one of
// them and read the queue of the lock through the other. The servers look
// at the database every 5 seconds here, so what one remembers of the rows
// of the other is seconds old. A client takes the lock through the first
// kine, and right after it another one comes: its acquire goes through the
// first kine, which tells it that the lock is taken, and its read of the
// queue goes through the second, which has seen neither key yet. That kine
// may not answer that nobody stands before the client: it has to read what
// is in the database now.
//
// A kine that reads the queue at the revision it remembers gives the lock
// to both.
func TestQueueReadThroughOtherKineDoesNotGrantTwice(t *testing.T) {
	s := newStand(t, standOptions{args: []string{"--datastore-poll-interval", "5s"}})
	a := s.contender("a", 0)
	a.ttl = longTTL
	first := a.contend(t.Context(), 0)
	if e := s.wait(t, first, patience, acquired, acquiredDead, refused); e.kind != acquired {
		t.Fatalf("the first client has not got the free lock: %s %s", e.kind, e.note)
	}
	b := s.contender("b", 0)
	b.ttl, b.reads = longTTL, s.kines[1].endpoint()
	second := b.contend(t.Context(), 0)
	wantAnswered(t, s, second, patience)

	wantWaiting(t, s, second, first, patience)
	read, came := s.said(second, queueRead)
	if !came {
		t.Fatalf("%s waits, but no read of the queue was answered by the second kine", second.who)
	}
	asked, _ := s.said(second, asked)
	if since := asked.at.Sub(held(t, s, first)); since > time.Second {
		t.Logf("the second client came %s after the first got the lock: the second kine may have seen the key by itself", since)
	}
	measured(t, "the read of the queue through the other kine, from the call of Lock", read.at.Sub(asked.at))

	wantUnlocked(t, s, first)
	gaveUp, got := wantHandOver(t, s, first, second)
	measured(t, "from the release to the lock of the next", got.Sub(gaveUp))
	wantUnlocked(t, s, second)
}

// held returns when the attempt got the lock.
func held(t *testing.T, s *stand, a *attempt) time.Time {
	t.Helper()
	e, came := s.said(a, acquired)
	if !came {
		t.Fatalf("%s has not got the lock", a.who)
	}
	return e.at
}

// The answers of the database take 2 seconds to the first kine. A client
// gives its acquire one second, runs out of it, and asks again on the same
// session: the key of the first acquire is in the database, and the second
// acquire is answered with it. The kine may not take that key away as
// something left by a request that failed: the client holds the lock by it.
// A second client waits all the time the first one holds, and gets the lock
// when it is given up.
func TestAcquireAskedAgainKeepsItsKey(t *testing.T) {
	const delay = 2 * time.Second
	s := newStand(t, standOptions{})
	a := s.contender("a", 0)
	a.ttl, a.gate, a.tries = longTTL, make(chan struct{}), []time.Duration{time.Second, 0}
	first := a.contend(t.Context(), 0)
	wantReady(t, s, first)
	s.inputs[0].delay(t, delay)
	close(a.gate)

	if e := s.wait(t, first, slowPatience, timedOut, acquired, acquiredDead, refused); e.kind != timedOut {
		t.Fatalf("the first acquire of %s: %s %s, want it to run out of its second", first.who, e.kind, e.note)
	}
	if e := s.wait(t, first, slowPatience, acquired, acquiredDead, refused); e.kind != acquired {
		t.Fatalf("the acquire asked again on the same session: %s %s, want the lock", e.kind, e.note)
	}
	took := wantAnswered(t, s, first, 0)
	measured(t, "the answer to the acquire asked again through a way with a delay of 2s", took)
	// the key the client holds by is the one of its first acquire, which
	// the kine has written although the client did not wait for the answer
	keys := lockKeys(t, s, 1)
	if len(keys) != 1 {
		t.Fatalf("the keys of the lock: %v, want the one key of the holder", keys)
	}

	b := s.contender("b", 1)
	b.ttl = longTTL
	second := b.contend(t.Context(), 0)
	wantAnswered(t, s, second, patience)
	wantWaiting(t, s, second, first, patience)
	// what a kine does to a key it takes for left over, it does within its
	// 5 seconds for an undo and a poll
	if e, came := s.waitFor(second, 2*calm, acquired, acquiredDead, refused); came {
		t.Fatalf("%s has stopped waiting while %s holds the lock: %s %s", second.who, first.who, e.kind, e.note)
	}
	if after := lockKeys(t, s, 1); len(after) != 2 || after[0] != keys[0] {
		t.Fatalf("the keys of the lock: %v, want the key of the holder %v first and the key of the waiting client", after, keys)
	}

	s.inputs[0].restore(t)
	wantUnlocked(t, s, first)
	gaveUp, got := wantHandOver(t, s, first, second)
	measured(t, "from the release to the lock of the next", got.Sub(gaveUp))
	wantUnlocked(t, s, second)
}

// lockKey is a key of the lock as a kine shows it.
type lockKey struct {
	name   string
	create int64
}

// lockKeys reads the keys of the lock through the kine, in the order of
// the queue.
func lockKeys(t *testing.T, s *stand, server int) []lockKey {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), requestLimit)
	defer cancel()
	resp, err := s.client(t, server).Get(ctx, lockName+"/", clientv3.WithPrefix(), clientv3.WithSort(clientv3.SortByCreateRevision, clientv3.SortAscend))
	if err != nil {
		t.Fatalf("reading the keys of the lock through kine %d: %v", server, err)
	}
	var keys []lockKey
	for _, kv := range resp.Kvs {
		keys = append(keys, lockKey{name: string(kv.Key), create: kv.CreateRevision})
	}
	return keys
}

// holdInsertOnce makes the database hold one insert for the time given: the
// first row of the kine named whose key begins with the prefix. The row has
// its number by then and is not committed.
func holdInsertOnce(t *testing.T, s *stand, server int, prefix string, held time.Duration) *sql.DB {
	t.Helper()
	db, err := sql.Open("pgx", s.database)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	hold := fmt.Sprintf(`CREATE FUNCTION ha_hold() RETURNS trigger AS $$
		BEGIN
			IF current_setting('application_name') = '%s' AND NEW.name LIKE '%s%%' AND NOT EXISTS (SELECT 1 FROM ha_held) THEN
				INSERT INTO ha_held VALUES (NEW.id);
				PERFORM pg_sleep(%d);
			END IF;
			RETURN NEW;
		END $$ LANGUAGE plpgsql`, kineName(server), prefix, held/time.Second)
	for _, statement := range []string{"CREATE TABLE ha_held (id BIGINT)", hold, "CREATE TRIGGER ha_hold AFTER INSERT ON kine FOR EACH ROW EXECUTE FUNCTION ha_hold()"} {
		if _, err := db.ExecContext(t.Context(), statement); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

// The row of the lease of a client is held for 7 seconds when the first
// kine inserts it. When it is committed the client takes the lock under
// that lease, and another client waits at the second kine. The second kine
// has met the number of the row of the lease as a hole: it may not take the
// key of the lock for a key whose lease is not there and delete it. The
// holder holds and the other client waits, also after the second kine is
// started anew and has read everything again, and until past its look for
// keys without a lease, which it takes once a minute.
func TestHeldLeaseInsertDoesNotOrphanLock(t *testing.T) {
	const (
		held = 7 * time.Second
		ttl  = 20
		// watched is how long the lock is watched after the restart: the
		// minute between two looks for keys without a lease, and some more
		watched = 70 * time.Second
	)
	s := newStand(t, standOptions{})
	db := holdInsertOnce(t, s, 0, "/kine/leases/", held)
	a := s.contender("a", 0)
	a.ttl = ttl
	began := time.Now()
	first := a.contend(t.Context(), 0)
	got := s.wait(t, first, patience, acquired, acquiredDead, refused)
	if got.kind != acquired {
		t.Fatalf("the client whose lease was held: %s %s, want the lock", got.kind, got.note)
	}
	var heldRow int64
	if err := db.QueryRowContext(t.Context(), "SELECT id FROM ha_held").Scan(&heldRow); err != nil {
		t.Fatalf("the held row: %v", err)
	}
	if took := got.at.Sub(began); took < held || heldRow >= got.rev {
		t.Fatalf("the lock came %s after the client began, at revision %d, with the held row %d; want not earlier than %s and the row of the lease below the key: the insert was not held", took, got.rev, heldRow, held)
	}
	measured(t, "from the start of a client whose lease row is held 7s to its lock", got.at.Sub(began))

	b := s.contender("b", 1)
	b.ttl = ttl
	second := b.contend(t.Context(), 0)
	wantAnswered(t, s, second, patience)
	// the time to live, the ticks of the lessor, a poll
	wantWaiting(t, s, second, first, patience)
	wantStillHeld(t, s, first, second, (ttl+3+1+2)*time.Second, got.rev)

	s.kines[1].restart(t)
	// the client of the kine that was killed may be refused: it comes again
	if e, came := s.waitFor(second, calm, refused, acquired, acquiredDead); came {
		if e.kind != refused {
			t.Fatalf("%s after the restart of its kine: %s %s while %s holds the lock", second.who, e.kind, e.note, first.who)
		}
		t.Logf("%s was refused at the restart of its kine: %s", second.who, e.note)
		second = b.contend(t.Context(), 0)
		wantAnswered(t, s, second, patience)
		wantWaiting(t, s, second, first, patience)
	}
	wantStillHeld(t, s, first, second, watched, got.rev)

	wantUnlocked(t, s, first)
	gaveUp, taken := wantHandOver(t, s, first, second)
	measured(t, "from the release to the lock of the next", taken.Sub(gaveUp))
	wantUnlocked(t, s, second)
}

// wantStillHeld watches for the time given that the holder holds, that the
// waiting client waits, and at the end that the key of the holder is the
// first of the queue, with the revision the holder got the lock at, as the
// kine with the numbers given show it: both, when none is given.
func wantStillHeld(t *testing.T, s *stand, holder, waiter *attempt, watched time.Duration, rev int64, servers ...int) {
	t.Helper()
	if e, came := s.waitFor(waiter, watched, acquired, acquiredDead, refused); came {
		t.Fatalf("%s has stopped waiting while %s holds the lock: %s %s", waiter.who, holder.who, e.kind, e.note)
	}
	if e, came := s.waitFor(holder, 0, lost, released, killed); came {
		t.Fatalf("the holder %s: %s %s, want it to hold the lock", holder.who, e.kind, e.note)
	}
	if len(servers) == 0 {
		servers = []int{0, 1}
	}
	for _, server := range servers {
		keys := lockKeys(t, s, server)
		if len(keys) != 2 || keys[0].create != rev {
			t.Fatalf("the keys of the lock through kine %d: %v, want the key of the holder, created at %d, and the key of the waiting client", server, keys, rev)
		}
	}
}
