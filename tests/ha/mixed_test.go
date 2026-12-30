//go:build ha

package ha

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
)

// What happens while the servers are replaced one by one: an old release
// of kine and the kine of the tree serve the same database.

const (
	// oldServer and newServer are the numbers of the two kine in the stand
	// of the mixed run.
	oldServer, newServer = 0, 1
	// oldTTL is the time to live of the keys written under a legacy lease
	// number, which is that time itself.
	oldTTL = 3
	// expiryLimit is how long after its time to live a key may still be
	// there: the old kine deletes on a timer of its own, started when its
	// poll has seen the key, and the machine is loaded.
	expiryLimit = 12 * time.Second
	// firstNewLease is the lowest number of a granted lease.
	firstNewLease = 1 << 30
)

// output returns what the server has written so far.
func (k *kine) output() string {
	if k.linux != "" {
		out, _ := exec.Command("docker", "logs", k.container).CombinedOutput()
		return string(out)
	}
	out, _ := os.ReadFile(k.log)
	return string(out)
}

// stored is a key as a kine shows it.
type stored struct {
	value          string
	create, change int64
}

// keysUnder reads the keys of the prefix through the client.
func keysUnder(t *testing.T, client *clientv3.Client, prefix string) map[string]stored {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), requestLimit)
	defer cancel()
	resp, err := client.Get(ctx, prefix, clientv3.WithPrefix())
	if err != nil {
		t.Fatalf("reading the keys of %s: %v", prefix, err)
	}
	keys := map[string]stored{}
	for _, kv := range resp.Kvs {
		keys[string(kv.Key)] = stored{value: string(kv.Value), create: kv.CreateRevision, change: kv.ModRevision}
	}
	return keys
}

// goneAt waits until the key is not there for the client and returns the
// moment; false when it is still there after the limit.
func goneAt(t *testing.T, client *clientv3.Client, key string, limit time.Duration) (time.Time, bool) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for {
		ctx, cancel := context.WithTimeout(t.Context(), requestLimit)
		resp, err := client.Get(ctx, key)
		cancel()
		at := time.Now()
		if err != nil {
			t.Fatalf("reading %s: %v", key, err)
		}
		if len(resp.Kvs) == 0 {
			return at, true
		}
		if at.After(deadline) {
			return at, false
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// mixed is the stand of the mixed run with a client of each kine.
type mixed struct {
	s       *stand
	clients [2]*clientv3.Client
}

func kindOf(server int) string {
	if server == oldServer {
		return "the old kine"
	}
	return "the new kine"
}

// An old release of kine, 0.16.10, and the kine of the tree on one
// database: what the clients of each get, and what each kine does to the
// keys of the other.
func TestMixedVersions(t *testing.T) {
	old := os.Getenv(oldEnv)
	if old == "" {
		t.Fatalf("%s is not set: the binary of kine 0.16.10 for Linux; scripts/test-ha downloads it", oldEnv)
	}
	s := newStand(t, standOptions{linux: [2]string{oldServer: old}})
	m := &mixed{s: s, clients: [2]*clientv3.Client{s.client(t, oldServer), s.client(t, newServer)}}

	steps := []struct {
		name string
		step func(*testing.T)
	}{
		{"the old kine refuses the lock as before", m.oldRefusesLock},
		{"a lease of the old kine gets no lock from the new one", m.oldLeaseGetsNoLock},
		{"keys under an old lease number expire", m.oldNumbersExpire},
		{"keys under a new lease live and end with it", m.newLeaseEnds},
		{"each kine sends the writes of the other to its watches", m.watchesSeeBoth},
		{"the old kine leaves the lock of the new one alone", m.lockIsLeftAlone},
		{"the old kine goes on", m.oldGoesOn},
		{"going back to the old kine and forth loses no key", m.backAndForth},
	}
	for _, step := range steps {
		// one stand for all: a step that has failed leaves it in a state
		// the next ones were not written for
		if !t.Run(step.name, step.step) {
			t.FailNow()
		}
	}
}

// A client that takes the lock through the old kine is refused, as it
// always was, and leaves no key of the lock behind.
func (m *mixed) oldRefusesLock(t *testing.T) {
	a := m.s.contender("old", oldServer).contend(t.Context(), 0)
	e := m.s.wait(t, a, patience, acquired, acquiredDead, refused)
	if e.kind != refused {
		t.Fatalf("a lock through the old kine: %s %s, want it refused", e.kind, e.note)
	}
	t.Logf("the old kine refuses: %s", e.note)
	if keys := lockKeys(t, m.s, newServer); len(keys) != 0 {
		t.Errorf("the keys of the lock after the refusal: %v, want none", keys)
	}
}

// Two clients that know both kine, as the upgrade lock of Talos does, get
// their lease from the old kine: both get the number 60, the time to live
// itself. Their acquire goes to the new kine, which may not take that
// number for a lease: the two would share one key and both hold the lock.
// Both are refused, and no key is written.
func (m *mixed) oldLeaseGetsNoLock(t *testing.T) {
	const ttl = 60
	results := make(chan error, 2)
	for range 2 {
		go func() {
			ctx, cancel := context.WithTimeout(t.Context(), requestLimit)
			defer cancel()
			grant, err := m.clients[oldServer].Grant(ctx, ttl)
			if err != nil {
				results <- fmt.Errorf("the grant of the old kine: %w", err)
				return
			}
			if grant.ID != ttl {
				results <- fmt.Errorf("the old kine has granted the lease %d, want the time to live, %d", grant.ID, ttl)
				return
			}
			session, err := concurrency.NewSession(m.clients[newServer], concurrency.WithLease(grant.ID), concurrency.WithContext(ctx))
			if err != nil {
				results <- fmt.Errorf("the session: %w", err)
				return
			}
			err = concurrency.NewMutex(session, lockName).Lock(ctx)
			if !errors.Is(err, rpctypes.ErrLeaseNotFound) {
				results <- fmt.Errorf("the acquire through the new kine under the lease %d of the old one: %v, want %v", grant.ID, err, rpctypes.ErrLeaseNotFound)
				return
			}
			results <- nil
		}()
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}
	// the old kine does not sort: it is asked for the keys as they come
	for server, client := range m.clients {
		if keys := keysUnder(t, client, lockName+"/"); len(keys) != 0 {
			t.Errorf("the keys of the lock through %s: %v, want none", kindOf(server), keys)
		}
	}
}

// kube-apiserver writes its events under a lease it has asked its kine
// for; the old kine answers with the time to live as the number. A key
// written under such a number through either kine is deleted when that
// time has passed, not earlier, and by either kine alone: also when the
// kine it was written through stands still from right after the write.
func (m *mixed) oldNumbersExpire(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), requestLimit)
	defer cancel()
	grant, err := m.clients[oldServer].Grant(ctx, oldTTL)
	if err != nil || grant.ID != oldTTL {
		t.Fatalf("the grant of the old kine: lease %v, error %v, want the lease %d", grant, err, oldTTL)
	}
	for _, alone := range []bool{false, true} {
		for writer := range m.s.kines {
			other := 1 - writer
			name := fmt.Sprintf("written through %s, both run", kindOf(writer))
			if alone {
				name = fmt.Sprintf("written through %s, deleted by %s alone", kindOf(writer), kindOf(other))
			}
			key := fmt.Sprintf("/registry/events/old-%d-%v", writer, alone)
			before := time.Now()
			if _, err := create(t.Context(), m.clients[writer], key, "event", grant.ID); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if alone {
				m.s.kines[writer].pause()
			}
			gone, went := goneAt(t, m.clients[other], key, oldTTL*time.Second+expiryLimit)
			if alone {
				m.s.kines[writer].resume()
			}
			lived := gone.Sub(before)
			if !went {
				t.Fatalf("%s: the key under the lease number %d is still there after %s", name, oldTTL, lived)
			}
			if lived < oldTTL*time.Second {
				t.Errorf("%s: the key under the lease number %d was gone after %s, want not earlier than its %d seconds", name, oldTTL, lived, oldTTL)
			}
			measured(t, "a key under an old lease number, from its write to its end: "+name, lived)
		}
	}
}

// A lease of the new kine has a number the old kine reads as a time to
// live of decades. A key under such a lease stays while the lease is
// renewed, for four times its time to live, through both kine; when the
// renewals stop, the new kine ends the lease and the key goes, not earlier
// than the time to live after the last renewal.
func (m *mixed) newLeaseEnds(t *testing.T) {
	const key = "/registry/events/new"
	ctx, cancel := context.WithTimeout(t.Context(), patience)
	defer cancel()
	client := m.clients[newServer]
	grant, err := client.Grant(ctx, oldTTL)
	if err != nil || grant.ID < firstNewLease {
		t.Fatalf("the grant of the new kine: lease %v, error %v, want a number from %d on", grant, err, firstNewLease)
	}
	if _, err := create(ctx, client, key, "event", grant.ID); err != nil {
		t.Fatal(err)
	}
	var renewedAt time.Time
	for began := time.Now(); time.Since(began) < 4*oldTTL*time.Second; time.Sleep(time.Second) {
		renewedAt = time.Now()
		if _, err := client.KeepAliveOnce(ctx, grant.ID); err != nil {
			t.Fatalf("a renewal of the lease through the new kine: %v", err)
		}
	}
	for server, c := range m.clients {
		if keys := keysUnder(t, c, key); len(keys) != 1 {
			t.Fatalf("the key under a renewed lease of the new kine, read through %s: %v, want it there", kindOf(server), keys)
		}
	}
	gone, went := goneAt(t, m.clients[oldServer], key, oldTTL*time.Second+expiryLimit)
	lived := gone.Sub(renewedAt)
	if !went {
		t.Fatalf("the key under a lease of the new kine is still there %s after the last renewal", lived)
	}
	if lived < oldTTL*time.Second {
		t.Errorf("the key under a lease of the new kine was gone %s after the last renewal, want not earlier than %d seconds", lived, oldTTL)
	}
	measured(t, "a key under a new lease, from the last renewal to its end", lived)
}

// A watch through either kine gets the writes made through the other.
func (m *mixed) watchesSeeBoth(t *testing.T) {
	const prefix = "/registry/mixed/"
	watchers := [2]*watcher{watch(t, m.clients[oldServer], prefix), watch(t, m.clients[newServer], prefix)}
	var keys []string
	for i := range 6 {
		key := fmt.Sprintf("%sk%d", prefix, i)
		if _, err := create(t.Context(), m.clients[i%2], key, "v", 0); err != nil {
			t.Fatalf("a write through %s: %v", kindOf(i%2), err)
		}
		keys = append(keys, key)
	}
	for server, w := range watchers {
		w.wantEvents(t, kindOf(server), keys)
	}
}

// A client holds the lock through the new kine for three times the time
// to live of its lease and more, another one waits: the old kine deletes
// neither the key of the lock nor the record of the lease, which it reads
// as plain keys, and the lock goes over when it is given up.
func (m *mixed) lockIsLeftAlone(t *testing.T) {
	s := m.s
	first := s.contender("h", newServer).contend(t.Context(), 0)
	held := s.wait(t, first, patience, acquired, acquiredDead, refused)
	if held.kind != acquired {
		t.Fatalf("a lock through the new kine: %s %s", held.kind, held.note)
	}
	second := s.contender("w", newServer).contend(t.Context(), 0)
	wantAnswered(t, s, second, patience)
	wantWaiting(t, s, second, first, patience)
	wantStillHeld(t, s, first, second, 3*sessionTTL*time.Second, held.rev, newServer)
	seen := keysUnder(t, m.clients[oldServer], lockName+"/")
	holders := 0
	for _, key := range seen {
		if key.create == held.rev {
			holders++
		}
	}
	if len(seen) != 2 || holders != 1 {
		t.Errorf("the keys of the lock as the old kine shows them: %v, want the key of the holder, created at %d, and the key of the waiting client", seen, held.rev)
	}
	if records := keysUnder(t, m.clients[oldServer], "/kine/leases/"); len(records) != 2 {
		t.Errorf("the records of the leases as the old kine shows them: %v, want the two of the sessions", records)
	}
	wantUnlocked(t, s, first)
	gaveUp, got := wantHandOver(t, s, first, second)
	measured(t, "from the release to the lock of the next, next to an old kine", got.Sub(gaveUp))
	wantUnlocked(t, s, second)
}

// After all that the old kine runs, has not panicked, and serves a write
// and a read.
func (m *mixed) oldGoesOn(t *testing.T) {
	k := m.s.kines[oldServer]
	if !k.running() {
		t.Fatal("the old kine has exited")
	}
	out := k.output()
	complaints := 0
	for line := range strings.SplitSeq(out, "\n") {
		if strings.Contains(line, "panic") || strings.Contains(line, "level=fatal") {
			t.Errorf("the old kine has written: %s", line)
		}
		if strings.Contains(line, "level=error") || strings.Contains(line, "ERRO") {
			complaints++
			if complaints <= 5 {
				t.Logf("the old kine has written: %s", line)
			}
		}
	}
	t.Logf("the old kine has written %d lines of errors", complaints)
	if _, err := create(t.Context(), m.clients[oldServer], "/registry/after", "v", 0); err != nil {
		t.Fatalf("a write through the old kine: %v", err)
	}
	if keys := keysUnder(t, m.clients[oldServer], "/registry/after"); len(keys) != 1 {
		t.Fatalf("a read through the old kine: %v, want the key written", keys)
	}
}

// The way back: the new kine is replaced by the old release on the same
// database, and later comes again. Every key written before is there with
// the same value and the same revisions through both servers at each step,
// with what was written meanwhile; and the lock is taken through the new
// kine when it is back.
func (m *mixed) backAndForth(t *testing.T) {
	const prefix = "/registry/back/"
	s := m.s
	write := func(from, to int) {
		t.Helper()
		for i := from; i < to; i++ {
			if _, err := create(t.Context(), m.clients[i%2], fmt.Sprintf("%sk%02d", prefix, i), fmt.Sprint(i), 0); err != nil {
				t.Fatalf("a write through server %d: %v", i%2, err)
			}
		}
	}
	same := func(when string, count int) map[string]stored {
		t.Helper()
		keys := keysUnder(t, m.clients[0], prefix)
		if other := keysUnder(t, m.clients[1], prefix); len(keys) != count || !maps.Equal(keys, other) {
			t.Fatalf("%s: the keys through the first server: %v, through the second: %v; want the same %d keys", when, keys, other, count)
		}
		return keys
	}
	write(0, 20)
	if _, err := update(t.Context(), m.clients[newServer], prefix+"k03", "changed by the new kine"); err != nil {
		t.Fatal(err)
	}
	before := same("before going back", 20)

	// a key under a lease of the new kine, which nobody renews, is left to
	// the old kine: it reads the number as a time to live of decades
	ctx, cancel := context.WithTimeout(t.Context(), patience)
	defer cancel()
	grant, err := m.clients[newServer].Grant(ctx, oldTTL)
	if err != nil {
		t.Fatal(err)
	}
	const left = "/registry/events/left"
	if _, err := create(ctx, m.clients[newServer], left, "event", grant.ID); err != nil {
		t.Fatal(err)
	}

	began := time.Now()
	s.kines[newServer].become(t, s.kines[oldServer].linux)
	measured(t, "the replacement of the new kine by the old one, to its first answer", time.Since(began))
	if after := same("with the old kine in the place of the new one", 20); !maps.Equal(after, before) {
		t.Fatalf("with the old kine in the place of the new one the keys are %v, want them as before: %v", after, before)
	}
	write(20, 25)
	if _, err := update(t.Context(), m.clients[newServer], prefix+"k04", "changed by the old kine"); err != nil {
		t.Fatal(err)
	}
	between := same("after the writes of two old kine", 25)
	_, went := goneAt(t, m.clients[oldServer], left, (oldTTL+3+2)*time.Second)
	t.Logf("a key under a lease of the new kine, with two old kine only: gone in %d seconds: %v", oldTTL+3+2, went)

	began = time.Now()
	s.kines[newServer].become(t, "")
	measured(t, "the replacement of the old kine by the new one, to its first answer", time.Since(began))
	if after := same("with the new kine back", 25); !maps.Equal(after, between) {
		t.Fatalf("with the new kine back the keys are %v, want them as before: %v", after, between)
	}
	for key, was := range before {
		if now := between[key]; now != was && key != prefix+"k04" {
			t.Errorf("the key %s was %v before going back and is %v after", key, was, now)
		}
	}
	if !went {
		gone, went := goneAt(t, m.clients[newServer], left, oldTTL*time.Second+expiryLimit)
		if !went {
			t.Errorf("the key under a lease of the new kine that nobody renews is still there %s after the new kine is back", gone.Sub(began))
		} else {
			measured(t, "a key under a dead lease of the new kine, from the return of the new kine to its end", gone.Sub(began))
		}
	}

	again, cancelAgain := context.WithTimeout(t.Context(), patience)
	defer cancelAgain()
	if _, err := comeBack(again, s, s.contender("back", newServer)); err != nil {
		t.Fatalf("a lock through the new kine after it is back: %v", err)
	}
	if _, err := create(t.Context(), m.clients[oldServer], prefix+"last", "v", 0); err != nil {
		t.Fatalf("a write through the old kine at the end: %v", err)
	}
	same("at the end", 26)
}
