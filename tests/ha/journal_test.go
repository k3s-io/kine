// Package ha holds the fault tests of two kine servers on one PostgreSQL:
// clients fight for a mutex of the stock etcd concurrency package while the
// servers, the clients and the way to the database are broken, and a
// checker reads the journal of what the clients saw. The stand needs docker
// and the build tag ha; the journal and its checker need neither.
package ha

import (
	"sync"
	"time"
)

// kind is what a client says in the journal.
type kind string

const (
	// asked: Lock is about to be called.
	asked kind = "asked"
	// txnSent and txnAnswered: the transaction of the acquire has left the
	// client, and its answer has come.
	txnSent     kind = "txn-sent"
	txnAnswered kind = "txn-answered"
	// ready: the session of the attempt is made, and the attempt waits at
	// the gate of its client before it calls Lock.
	ready kind = "ready"
	// timedOut: a call of Lock has run out of the time the client gave it;
	// the attempt calls Lock again on the same session.
	timedOut kind = "timed-out"
	// queueRead: a read of the queue of the lock was answered by the
	// server the client sends its reads to, apart from the rest.
	queueRead kind = "queue-read"
	// watching: the watch of a waiting client is open at the server: from
	// here on the client waits for the key before its own to go.
	watching kind = "watching"
	// acquired: Lock has returned without an error on a session that is
	// alive. The hold begins.
	acquired kind = "acquired"
	// acquiredDead: Lock has returned without an error, but the session had
	// ended by then. No hold begins.
	acquiredDead kind = "acquired-dead"
	// refused: the attempt has ended without the lock.
	refused kind = "refused"
	// renewed: an answer to a keep alive of the session has come.
	renewed kind = "renewed"
	// released: Unlock is about to be called. The hold ends.
	released kind = "released"
	// unlocked: Unlock has returned.
	unlocked kind = "unlocked"
	// lost: the client has seen its session end or the deadline of its
	// lease pass. The hold ends.
	lost kind = "lost"
	// killed: the client is about to be killed. The hold ends.
	killed kind = "killed"
)

// endsHold tells whether the kind is the last word of a hold.
func (k kind) endsHold() bool {
	return k == released || k == lost || k == killed
}

// event is one line of the journal.
type event struct {
	// at is taken by the client: after the return of the call for what
	// begins a hold, before the call for what ends it.
	at time.Time
	// who is one attempt of one client: a session of its own.
	who  string
	kind kind
	// rev is the revision of the header of the lock, with acquired.
	rev  int64
	note string
}

// journal is what all the clients of one test have seen, in the order they
// said it.
type journal struct {
	mu      sync.Mutex
	events  []event
	changed chan struct{}
}

func newJournal() *journal {
	return &journal{changed: make(chan struct{})}
}

func (j *journal) add(e event) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.events = append(j.events, e)
	close(j.changed)
	j.changed = make(chan struct{})
}

// read returns the events so far and a channel that is closed at the next
// one.
func (j *journal) read() ([]event, <-chan struct{}) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return append([]event(nil), j.events...), j.changed
}
