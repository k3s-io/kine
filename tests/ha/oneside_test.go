//go:build ha

package ha

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// The scenarios where one of the two kine is in trouble alone: its way to
// the database is cut or slow, it is started anew, a row of somebody else
// stands in its way.

// running tells whether the server has not exited.
func (k *kine) running() bool {
	k.mu.Lock()
	exited := k.exited
	k.mu.Unlock()
	if exited == nil {
		return false
	}
	select {
	case <-exited:
		return false
	default:
		return true
	}
}

// cutForHolderKine breaks the way of the kine of the holder to the
// database. The holder cannot renew its lease and sees its session end not
// later than the time to live after the cut. The client of the other kine
// gets the lock after that moment, when its kine has ended the lease. When
// the way is back, the first kine serves a new client without a restart.
func cutForHolderKine(t *testing.T, cut func(input, testing.TB)) {
	s := newStand(t, standOptions{})
	first, second := holderAndWaiter(t, s, sessionTTL)
	ctx, cancel := context.WithTimeout(t.Context(), requestLimit)
	defer cancel()
	renewedAt, err := first.renewOnce(ctx)
	if err != nil {
		t.Fatalf("the last keep alive of the holder: %v", err)
	}
	cutAt := time.Now()
	cut(s.inputs[0], t)

	end := s.wait(t, first, patience, lost, released, killed)
	if end.kind != lost {
		t.Fatalf("the holder: %s %s, want it to see its session end", end.kind, end.note)
	}
	// a second on top: the stock client looks at its deadlines once a second
	if took := end.at.Sub(cutAt); took > (sessionTTL+1)*time.Second {
		t.Errorf("the holder has seen its session end %s after the cut, want not later than the %d seconds of the lease", took, sessionTTL)
	}
	measured(t, "from the cut to the end of the session of the holder", end.at.Sub(cutAt))

	gaveUp, got := wantHandOver(t, s, first, second)
	if lived := got.Sub(renewedAt); lived < sessionTTL*time.Second {
		t.Errorf("the second client has got the lock %s after the last renewal of the lease of the holder, want not earlier than %d seconds", lived, sessionTTL)
	}
	if waited := got.Sub(cutAt); waited > handOverLimit {
		t.Errorf("the second client has got the lock %s after the cut, want not later than %s", waited, handOverLimit)
	}
	measured(t, "from the cut to the lock of the next", got.Sub(cutAt))
	measured(t, "from the end of the session of the holder to the lock of the next", got.Sub(gaveUp))

	s.inputs[0].restore(t)
	backAt := time.Now()
	wantUnlocked(t, s, second)
	again, cancelAgain := context.WithTimeout(t.Context(), patience)
	defer cancelAgain()
	at, err := comeBack(again, s, first.c)
	if err != nil {
		t.Fatalf("a new client of the kine whose way is back: %v", err)
	}
	if !s.kines[0].running() {
		t.Fatal("the kine whose way was cut has exited")
	}
	measured(t, "from the return of the way to the lock of a new client of that kine", at.Sub(backAt))
}

// The way of the kine of the holder to the database is cut, as a network
// that went silent and as a database that refuses connections.
func TestCutDatabaseForHolderKine(t *testing.T) {
	t.Run("stalled", func(t *testing.T) { cutForHolderKine(t, input.stall) })
	t.Run("refused", func(t *testing.T) { cutForHolderKine(t, input.refuse) })
}

// The kine of the holder is killed and started anew at once. The lease is
// in the database: the holder renews it through the new process and keeps
// the lock, the other client waits, and the lock goes over when the holder
// gives it up.
//
// The leases are of 6 seconds, as where the database is away for 2 seconds:
// a lease of 3 seconds is up to 1.5 seconds old at the kill, and the stock
// client comes back to a server that was away a second or more after it is
// there again.
func TestRestartKineUnderHolder(t *testing.T) {
	const (
		ttl = 6
		// quiet is how long after the restart nothing may happen: the time
		// to live, the ticks of the other kine, a poll, and some more
		quiet = (ttl + 3 + 1 + 2) * time.Second
	)
	s := newStand(t, standOptions{})
	first, second := holderAndWaiter(t, s, ttl)
	began := time.Now()
	s.kines[0].restart(t)
	measured(t, "the restart of a kine, from the kill to its first answer", time.Since(began))

	if e, came := s.waitFor(first, quiet, lost, killed); came {
		t.Fatalf("the holder has lost the lock over a restart of its kine that took %s, with leases of %d seconds: %s", time.Since(began), ttl, e.note)
	}
	if e, came := s.waitFor(second, 0, acquired, acquiredDead, refused); came {
		t.Fatalf("the waiting client has stopped waiting while the holder holds: %s %s", e.kind, e.note)
	}
	renewals := 0
	events, _ := s.journal.read()
	for _, e := range events {
		if e.who == first.who && e.kind == renewed && e.at.After(began) {
			renewals++
		}
	}
	if renewals == 0 {
		t.Fatalf("the lease of the holder was not renewed once in %s after the restart of its kine", quiet)
	}

	wantUnlocked(t, s, first)
	gaveUp, got := wantHandOver(t, s, first, second)
	measured(t, "from the release after a restart to the lock of the next", got.Sub(gaveUp))
	wantUnlocked(t, s, second)
}

// create writes a key that is not there the way kube-apiserver does, and
// returns the revision of the write.
func create(ctx context.Context, client *clientv3.Client, key, value string, lease clientv3.LeaseID) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, requestLimit)
	defer cancel()
	resp, err := client.Txn(ctx).
		If(clientv3.Compare(clientv3.ModRevision(key), "=", 0)).
		Then(clientv3.OpPut(key, value, clientv3.WithLease(lease))).
		Else(clientv3.OpGet(key)).Commit()
	if err != nil {
		return 0, err
	}
	if !resp.Succeeded {
		return 0, fmt.Errorf("the key %s is there already", key)
	}
	return resp.Header.Revision, nil
}

// update writes a key that is there the way kube-apiserver does.
func update(ctx context.Context, client *clientv3.Client, key, value string) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, requestLimit)
	defer cancel()
	now, err := client.Get(ctx, key)
	if err != nil {
		return 0, err
	}
	if len(now.Kvs) != 1 {
		return 0, fmt.Errorf("the key %s is not there", key)
	}
	resp, err := client.Txn(ctx).
		If(clientv3.Compare(clientv3.ModRevision(key), "=", now.Kvs[0].ModRevision)).
		Then(clientv3.OpPut(key, value)).
		Else(clientv3.OpGet(key)).Commit()
	if err != nil {
		return 0, err
	}
	if !resp.Succeeded {
		return 0, fmt.Errorf("the key %s was written by somebody else", key)
	}
	return resp.Header.Revision, nil
}

// rowsOf counts the rows of a key in the database.
func rowsOf(t *testing.T, db *sql.DB, key string) int {
	t.Helper()
	var rows int
	if err := db.QueryRowContext(t.Context(), "SELECT count(*) FROM kine WHERE name = $1", key).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	return rows
}

// A key is written 30 times, the lock is taken, and a client asks for a
// compaction up to the revision of the moment. The old rows of the key go;
// the key of the lock stays as it is, with the revision it was created at,
// through both kine; the client that waits goes on waiting and gets the
// lock when the holder gives it up.
func TestCompactionWhileHeld(t *testing.T) {
	const writes = 30
	s := newStand(t, standOptions{args: []string{"--compact-min-retain", "0"}})
	db, err := sql.Open("pgx", s.database)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	client := s.client(t, 0)
	const churned = "/ha/churned"
	if _, err := create(t.Context(), client, churned, "0", 0); err != nil {
		t.Fatal(err)
	}
	for i := 1; i < writes; i++ {
		if _, err := update(t.Context(), client, churned, fmt.Sprint(i)); err != nil {
			t.Fatal(err)
		}
	}
	first, second := holderAndWaiter(t, s, sessionTTL)
	before := [2][]lockKey{lockKeys(t, s, 0), lockKeys(t, s, 1)}
	held, _ := s.said(first, acquired)
	if len(before[0]) != 2 || before[0][0].create != held.rev {
		t.Fatalf("the keys of the lock: %v, want the key of the holder, created at %d, and the key of the waiting client", before[0], held.rev)
	}
	if rows := rowsOf(t, db, churned); rows != writes {
		t.Fatalf("the key written %d times has %d rows before the compaction", writes, rows)
	}

	ctx, cancel := context.WithTimeout(t.Context(), requestLimit)
	defer cancel()
	now, err := client.Get(ctx, churned)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Compact(ctx, now.Header.Revision); err != nil {
		t.Fatalf("the compaction up to revision %d: %v", now.Header.Revision, err)
	}
	if rows := rowsOf(t, db, churned); rows != 1 {
		t.Fatalf("the key written %d times has %d rows after the compaction up to revision %d, want its last row only: nothing was compacted", writes, rows, now.Header.Revision)
	}

	wantWaiting(t, s, second, first, patience)
	for server := range s.kines {
		if after := lockKeys(t, s, server); !slices.Equal(after, before[server]) {
			t.Errorf("the keys of the lock through kine %d after the compaction: %v, want them as before: %v", server, after, before[server])
		}
	}
	wantUnlocked(t, s, first)
	gaveUp, got := wantHandOver(t, s, first, second)
	measured(t, "from the release after a compaction to the lock of the next", got.Sub(gaveUp))
	wantUnlocked(t, s, second)
}

// Every answer of the database takes 10 seconds to the second kine: its
// poll stands most of the time and sees the renewals of the lease of the
// holder late, long after the time to live of the lease. The holder renews
// through the first kine. The second kine may not end that lease by what
// it has not seen: the holder holds for half a minute, and can give the
// lock up. When the way is fast again, a client of the second kine gets
// the lock.
func TestStalledPollDoesNotKillLease(t *testing.T) {
	const (
		delay = 10 * time.Second
		// watched: the time to live and the ticks of the second kine, after
		// which it wants to end the lease, and two of its slow requests
		watched = (sessionTTL+3)*time.Second + 2*delay + 4*time.Second
	)
	s := newStand(t, standOptions{})
	slow, err := sql.Open("pgx", s.through[1])
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Close()
	if err := slow.PingContext(t.Context()); err != nil {
		t.Fatal(err)
	}
	first, second := holderAndWaiter(t, s, sessionTTL)
	held, _ := s.said(first, acquired)

	s.inputs[1].delay(t, delay)
	began := time.Now()
	var one int
	if err := slow.QueryRowContext(t.Context(), "SELECT 1").Scan(&one); err != nil {
		t.Fatalf("a request through the slow way: %v", err)
	}
	if took := time.Since(began); took < delay {
		t.Fatalf("a request through the way of the second kine took %s, want not less than %s: the delay is not there", took, delay)
	}
	if e, came := s.waitFor(first, time.Until(began.Add(watched)), lost, killed); came {
		t.Fatalf("the holder, renewed through the first kine, has lost the lock %s after the way of the second kine became slow: %s", e.at.Sub(began), e.note)
	}
	// the waiting client cannot renew its own lease through the slow kine:
	// it may be refused in the end, it may not get the lock
	if e, came := s.waitFor(second, 0, acquired, acquiredDead); came {
		t.Fatalf("the waiting client: %s %s while the holder holds", e.kind, e.note)
	}
	if keys := lockKeys(t, s, 0); len(keys) == 0 || keys[0].create != held.rev {
		t.Fatalf("the keys of the lock through the first kine: %v, want the key of the holder, created at %d, first", keys, held.rev)
	}
	renewals := 0
	events, _ := s.journal.read()
	for _, e := range events {
		if e.who == first.who && e.kind == renewed && e.at.After(began) {
			renewals++
		}
	}
	t.Logf("the holder has renewed its lease %d times in %s", renewals, watched)

	s.inputs[1].restore(t)
	backAt := time.Now()
	wantUnlocked(t, s, first)
	again, cancel := context.WithTimeout(t.Context(), patience)
	defer cancel()
	at, err := comeBack(again, s, s.contender("c", 1))
	if err != nil {
		t.Fatalf("a new client of the kine whose way is fast again: %v", err)
	}
	measured(t, "from the return of the fast way to the lock of a new client of that kine", at.Sub(backAt))
}

// seen is one event of a watch and when it came.
type seen struct {
	key string
	rev int64
	at  time.Time
}

// watcher collects the events of a watch of a prefix.
type watcher struct {
	mu     sync.Mutex
	events []seen
	failed error
}

// watch opens a watch of the prefix through the client and returns when
// the server has created it.
func watch(t *testing.T, client *clientv3.Client, prefix string) *watcher {
	t.Helper()
	w := &watcher{}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	answers := client.Watch(ctx, prefix, clientv3.WithPrefix(), clientv3.WithCreatedNotify())
	select {
	case created := <-answers:
		if !created.Created || created.Err() != nil {
			t.Fatalf("the watch of %s: created %v, error %v", prefix, created.Created, created.Err())
		}
	case <-time.After(patience):
		t.Fatalf("the watch of %s was not created in %s", prefix, patience)
	}
	go func() {
		for answer := range answers {
			at := time.Now()
			w.mu.Lock()
			if err := answer.Err(); err != nil {
				w.failed = err
			}
			for _, e := range answer.Events {
				w.events = append(w.events, seen{key: string(e.Kv.Key), rev: e.Kv.ModRevision, at: at})
			}
			w.mu.Unlock()
		}
	}()
	return w
}

// got returns the events so far.
func (w *watcher) got() ([]seen, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.events), w.failed
}

// wantEvents waits until the watch has as many events as there are keys,
// leaves it a moment for one too many, and checks that the events are of
// these keys in this order, each once, with rising revisions.
func (w *watcher) wantEvents(t *testing.T, name string, keys []string) []seen {
	t.Helper()
	deadline := time.Now().Add(patience)
	for {
		events, err := w.got()
		if err != nil {
			t.Fatalf("the watch through %s: %v", name, err)
		}
		if len(events) >= len(keys) || time.Now().After(deadline) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	time.Sleep(time.Second)
	events, _ := w.got()
	var names []string
	for i, e := range events {
		names = append(names, e.key)
		if i > 0 && e.rev <= events[i-1].rev {
			t.Errorf("the watch through %s: the event of %s at revision %d came after revision %d", name, e.key, e.rev, events[i-1].rev)
		}
	}
	if !slices.Equal(names, keys) {
		t.Fatalf("the watch through %s has seen %v, want %v, each once and in this order", name, names, keys)
	}
	return events
}

// A row of somebody else is inserted into the table of kine and not
// committed for 20 seconds: its number is taken, and neither kine can know
// what will be there. Keys written meanwhile get higher numbers.
//
//   - The watches through both kine stand: an event above the hole is not
//     sent before the row of the hole is known. After the commit they send
//     everything, each event once, in the order of the numbers.
//   - An acquire with 5 seconds for it ends at its deadline: its key is
//     above the hole. A lock held from before is not lost, and can be
//     given up while the row is stuck.
//   - After the commit the lock is taken again through both kine, with no
//     restart.
func TestStuckInsertBlocksThenRecovers(t *testing.T) {
	const (
		stuck  = 20 * time.Second
		limit  = 5 * time.Second
		prefix = "/ha/stuck/"
	)
	s := newStand(t, standOptions{})
	db, err := sql.Open("pgx", s.database)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	clients := [2]*clientv3.Client{s.client(t, 0), s.client(t, 1)}
	watchers := [2]*watcher{watch(t, clients[0], prefix), watch(t, clients[1], prefix)}
	a := s.contender("a", 0)
	first := a.contend(t.Context(), 0)
	if e := s.wait(t, first, patience, acquired, acquiredDead, refused); e.kind != acquired {
		t.Fatalf("the first client has not got the free lock: %s %s", e.kind, e.note)
	}

	foreign, err := db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = foreign.Rollback() }()
	var hole int64
	err = foreign.QueryRowContext(t.Context(), `INSERT INTO kine(name, created, deleted, create_revision, prev_revision, lease, value, old_value)
		VALUES ($1, 1, 0, 0, 0, 0, 'foreign', NULL) RETURNING id`, prefix+"foreign").Scan(&hole)
	if err != nil {
		t.Fatalf("the insert of somebody else: %v", err)
	}
	stuckAt := time.Now()
	keys := []string{prefix + "foreign"}
	for i := range 4 {
		key := fmt.Sprintf("%sk%d", prefix, i)
		rev, err := create(t.Context(), clients[i%2], key, "v", 0)
		if err != nil {
			t.Fatalf("a write through kine %d while a row is stuck: %v", i%2, err)
		}
		if rev <= hole {
			t.Fatalf("the key %s was written at revision %d, want it above the stuck row %d", key, rev, hole)
		}
		keys = append(keys, key)
	}

	b := s.contender("b", 1)
	b.tries = []time.Duration{limit}
	second := b.contend(t.Context(), 0)
	asked := s.wait(t, second, patience, asked, refused)
	out := s.wait(t, second, patience, acquired, acquiredDead, refused)
	if _, ranOut := s.said(second, timedOut); out.kind != refused || !ranOut || out.at.Sub(asked.at) < limit || !strings.Contains(out.note, "deadline") {
		t.Fatalf("the acquire above the stuck row: %s %q %s after it was asked, want it refused at its deadline of %s", out.kind, out.note, out.at.Sub(asked.at), limit)
	}
	measured(t, "an acquire above a stuck row, from the call of Lock to its refusal", out.at.Sub(asked.at))

	// past the time to live and the ticks of the other kine, which has not
	// seen a renewal since the row is stuck
	if e, came := s.waitFor(first, time.Until(stuckAt.Add((sessionTTL+3+2)*time.Second)), lost, killed); came {
		t.Fatalf("the holder has lost the lock %s after a row got stuck: %s", e.at.Sub(stuckAt), e.note)
	}
	wantUnlocked(t, s, first)
	for i, w := range watchers {
		if events, err := w.got(); len(events) != 0 || err != nil {
			t.Fatalf("the watch through kine %d has sent %v, error %v, while the row %d is stuck: want nothing", i, events, err, hole)
		}
	}

	time.Sleep(time.Until(stuckAt.Add(stuck)))
	for i, w := range watchers {
		if events, _ := w.got(); len(events) != 0 {
			t.Fatalf("the watch through kine %d has sent %v while the row %d is stuck: want nothing", i, events, hole)
		}
	}
	committing := time.Now()
	if err := foreign.Commit(); err != nil {
		t.Fatal(err)
	}
	for i, w := range watchers {
		events := w.wantEvents(t, fmt.Sprintf("kine %d", i), keys)
		if events[0].rev != hole {
			t.Errorf("the watch through kine %d: the first event is at revision %d, want the row that was stuck, %d", i, events[0].rev, hole)
		}
		if events[0].at.Before(committing) {
			t.Errorf("the watch through kine %d has sent its first event %s before the commit", i, committing.Sub(events[0].at))
		}
		measured(t, "from the commit of a stuck row to the last event of the watch", events[len(events)-1].at.Sub(committing))
	}

	for _, c := range []*contender{s.contender("c", 0), s.contender("d", 1)} {
		ctx, cancel := context.WithTimeout(t.Context(), patience)
		at, err := comeBack(ctx, s, c)
		cancel()
		if err != nil {
			t.Fatalf("a new client after the commit of the stuck row: %v", err)
		}
		measured(t, "from the commit of a stuck row to the lock of a new client", at.Sub(committing))
	}
	for i, k := range s.kines {
		if !k.running() {
			t.Errorf("kine %d has exited", i)
		}
	}
}

// connections samples how many sessions each kine has in the database
// until the context is done, and returns the most it has seen of each.
func connections(ctx context.Context, db *sql.DB) (most [2]int, samples int, err error) {
	for ctx.Err() == nil {
		rows, err := db.QueryContext(context.WithoutCancel(ctx), "SELECT application_name, count(*) FROM pg_stat_activity WHERE datname = current_database() GROUP BY 1")
		if err != nil {
			return most, samples, err
		}
		for rows.Next() {
			var name string
			var count int
			if err := rows.Scan(&name, &count); err != nil {
				rows.Close()
				return most, samples, err
			}
			for i := range most {
				if name == kineName(i) {
					most[i] = max(most[i], count)
				}
			}
		}
		if err := rows.Close(); err != nil {
			return most, samples, err
		}
		samples++
		sleep(ctx, 50*time.Millisecond)
	}
	return most, samples, nil
}

// Each kine may open 5 connections to the database. Four clients, two at
// each kine, take the lock in turns for 10 seconds, so that there are four
// sessions and three clients waiting at any time: neither kine has more
// than its 5 sessions in the database at any moment, and every client has
// held the lock.
func TestConnectionsStayWithinPool(t *testing.T) {
	const (
		pool   = 5
		length = 10 * time.Second
	)
	s := newStand(t, standOptions{args: []string{"--datastore-max-open-connections", fmt.Sprint(pool)}})
	db, err := sql.Open("pgx", s.database)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(t.Context(), length)
	defer cancel()
	contenders := []*contender{s.contender("a", 0), s.contender("b", 1), s.contender("c", 0), s.contender("d", 1)}
	var clients sync.WaitGroup
	for _, c := range contenders {
		clients.Go(func() {
			for ctx.Err() == nil {
				a := c.contend(ctx, 150*time.Millisecond)
				<-a.finished
				if _, held := s.said(a, acquired); !held {
					sleep(ctx, 100*time.Millisecond)
				}
			}
		})
	}
	most, samples, err := connections(ctx, db)
	if err != nil {
		t.Fatalf("counting the sessions of the database: %v", err)
	}
	clients.Wait()

	t.Logf("the most sessions in the database in %d looks: kine 0 %d, kine 1 %d, of %d allowed", samples, most[0], most[1], pool)
	for i, count := range most {
		if count > pool {
			t.Errorf("kine %d had %d sessions in the database at once, want not more than its %d", i, count, pool)
		}
		if count == 0 {
			t.Errorf("no session of kine %d was seen in the database: the count has shown nothing", i)
		}
	}
	events, _ := s.journal.read()
	holds := map[string]int{}
	for _, h := range holdsOf(events) {
		name, _, _ := strings.Cut(h.who, "#")
		holds[name]++
	}
	t.Logf("holds by client: %v", holds)
	for _, c := range contenders {
		if holds[c.name] == 0 {
			t.Errorf("client %s has not held the lock in %s with %d connections for each kine", c.name, length, pool)
		}
	}
}
