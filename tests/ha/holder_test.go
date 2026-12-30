//go:build ha

package ha

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// A client of the stand takes the mutex with the stock concurrency package
// and says in the journal what it sees. The checker believes the journal,
// so a hold in it is never longer than what the client may take for its
// own:
//
//   - it begins when Lock has returned, with the time taken after the
//     return, and only when the session is alive at that moment;
//   - it ends at the first of: Unlock is about to be called, with the time
//     taken before the call; the session is done; the deadline of the lease
//     has passed, which the client counts as the stock one does, from the
//     arrival of the last keep alive answer, and from before the grant
//     until the first one. The stock client looks at the deadlines once a
//     second, so the session is done up to a second later than the timer of
//     this client fires;
//   - a killed client ends its hold at the moment taken right before it is
//     killed. A dead process does nothing under the lock after that moment.
//     What it has sent before and what arrives later is not a hold: only
//     the revision of the lock guards against it, and the checker looks at
//     the order of revisions apart from the times.
//
// A client is killed inside the test process: its connection is closed
// with no Unlock and no revoke of the lease, which is what a kine server
// sees of a client that got kill -9.

const (
	// lockName is the mutex all the clients fight for.
	lockName = "/ha/lock"
	// sessionTTL is the time to live of the lease of a session, in seconds.
	sessionTTL = 3
	// requestLimit is how long one request of a client may take when
	// nothing is broken, on a loaded machine.
	requestLimit = 30 * time.Second
)

// contender is one client: it comes for the lock again and again, each
// time in a new attempt with a new connection and a new session.
type contender struct {
	s    *stand
	name string
	// endpoints are the kine servers the client knows. With more than one
	// the stock client sends its requests to any of them.
	endpoints []string
	// ttl is the time to live of the sessions, in seconds.
	ttl int64
	// gate, when it is set, holds every attempt after its session is made:
	// the attempt says ready and calls Lock when the gate is closed.
	gate chan struct{}
	// tries are the times the calls of Lock of one attempt get, one after
	// another on the same session; zero is no limit. A call that runs out
	// of its time is followed by the next one. Without tries an attempt
	// calls Lock once, with no limit.
	tries []time.Duration
	// reads, when it is set, is the kine the reads of the client go to,
	// while everything else goes to the endpoints: the worst a client that
	// knows two servers can meet, its key written through one of them and
	// the queue read through the other.
	reads string

	mu       sync.Mutex
	attempts int
	current  *attempt
}

// contender makes a client of the kine servers with the numbers given.
func (s *stand) contender(name string, servers ...int) *contender {
	c := &contender{s: s, name: name, ttl: sessionTTL}
	for _, server := range servers {
		c.endpoints = append(c.endpoints, s.kines[server].endpoint())
	}
	return c
}

// attempt is one try of a client to take the lock and hold it.
type attempt struct {
	c   *contender
	who string
	// holdFor is how long the attempt holds the lock before it gives it up
	// by itself; zero is until release is called.
	holdFor time.Duration

	// mu guards the journal of the attempt: after its last word, said by
	// end, nothing more is written.
	mu     sync.Mutex
	ended  bool
	client *clientv3.Client
	lease  clientv3.LeaseID
	// reads is the connection the reads go through, when the client has a
	// server of its own for them.
	reads *grpc.ClientConn

	// deadline is when the lease ends for the client, in nanoseconds of
	// Unix time.
	deadline atomic.Int64

	cancel      context.CancelFunc
	releaseOnce sync.Once
	releasing   chan struct{}
	finished    chan struct{}
}

// contend starts an attempt. It goes on until the lock was held and given
// up, the attempt was refused or killed, or the context is done.
func (c *contender) contend(ctx context.Context, holdFor time.Duration) *attempt {
	c.mu.Lock()
	c.attempts++
	a := &attempt{
		c: c, who: fmt.Sprintf("%s#%d", c.name, c.attempts), holdFor: holdFor,
		releasing: make(chan struct{}), finished: make(chan struct{}),
	}
	c.current = a
	c.mu.Unlock()
	c.s.mu.Lock()
	c.s.attempts = append(c.s.attempts, a)
	c.s.mu.Unlock()
	ctx, a.cancel = context.WithCancel(ctx)
	go a.run(ctx)
	return a
}

// say writes into the journal unless the attempt has said its last word.
func (a *attempt) say(k kind, at time.Time, rev int64, note string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.ended {
		return false
	}
	a.c.s.journal.add(event{at: at, who: a.who, kind: k, rev: rev, note: note})
	return true
}

// end says the last word of the attempt; only the first call does.
func (a *attempt) end(k kind, at time.Time, note string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.ended {
		return false
	}
	a.ended = true
	a.c.s.journal.add(event{at: at, who: a.who, kind: k, note: note})
	return true
}

// release asks the attempt to give the lock up.
func (a *attempt) release() {
	a.releaseOnce.Do(func() { close(a.releasing) })
}

// kill ends the attempt as kill -9 of the client would and returns the
// moment taken before it.
func (a *attempt) kill() time.Time {
	at := time.Now()
	a.end(killed, at, "")
	a.cancel()
	a.mu.Lock()
	client := a.client
	a.mu.Unlock()
	if client != nil {
		client.Close()
	}
	return at
}

// renewOnce renews the lease of the session by a request of its own and
// returns the moment before the request was sent: the server has renewed
// the lease not earlier than that.
func (a *attempt) renewOnce(ctx context.Context) (time.Time, error) {
	a.mu.Lock()
	client, lease := a.client, a.lease
	a.mu.Unlock()
	before := time.Now()
	_, err := client.KeepAliveOnce(ctx, lease)
	return before, err
}

// journalTxn says when the transaction of the acquire is sent and
// answered: Lock sends one transaction, and nothing else of a client does.
func (a *attempt) journalTxn(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	if method == "/etcdserverpb.KV/Range" && a.reads != nil {
		err := a.reads.Invoke(ctx, method, req, reply, opts...)
		if err == nil {
			a.say(queueRead, time.Now(), 0, "")
		}
		return err
	}
	if method != "/etcdserverpb.KV/Txn" {
		return invoker(ctx, method, req, reply, cc, opts...)
	}
	a.say(txnSent, time.Now(), 0, "")
	err := invoker(ctx, method, req, reply, cc, opts...)
	note := ""
	if err != nil {
		note = err.Error()
	}
	a.say(txnAnswered, time.Now(), 0, note)
	return err
}

// journalWatch says when the server has answered the first watch of the
// client: Lock opens one when the lock is taken, to wait for its turn.
func (a *attempt) journalWatch(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	stream, err := streamer(ctx, desc, cc, method, opts...)
	if err != nil || method != "/etcdserverpb.Watch/Watch" {
		return stream, err
	}
	return &watchStream{ClientStream: stream, a: a}, nil
}

// watchStream is the stream of the watches of an attempt.
type watchStream struct {
	grpc.ClientStream
	a    *attempt
	once sync.Once
}

// RecvMsg passes the answers of the server on; the first one says that a
// watch was created.
func (w *watchStream) RecvMsg(m any) error {
	err := w.ClientStream.RecvMsg(m)
	if err == nil {
		w.once.Do(func() { w.a.say(watching, time.Now(), 0, "") })
	}
	return err
}

func (a *attempt) run(ctx context.Context) {
	defer close(a.finished)
	defer a.cancel()
	if a.c.reads != "" {
		reads, err := grpc.NewClient(a.c.reads, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			a.end(refused, time.Now(), "client of the reads: "+err.Error())
			return
		}
		defer reads.Close()
		a.reads = reads
	}
	client, err := clientv3.New(clientv3.Config{
		Endpoints: a.c.endpoints, DialTimeout: 5 * time.Second, Logger: zap.NewNop(), Context: ctx,
		DialOptions: []grpc.DialOption{grpc.WithChainUnaryInterceptor(a.journalTxn), grpc.WithChainStreamInterceptor(a.journalWatch)},
	})
	if err != nil {
		a.end(refused, time.Now(), "client: "+err.Error())
		return
	}
	// without a revoke: an attempt that has not given the lock up by
	// Unlock leaves its lease to the servers, as a dead client does
	defer client.Close()

	beforeGrant := time.Now()
	grant, err := client.Grant(ctx, a.c.ttl)
	if err != nil {
		a.end(refused, time.Now(), "grant: "+err.Error())
		return
	}
	a.deadline.Store(beforeGrant.Add(time.Duration(a.c.ttl) * time.Second).UnixNano())
	a.mu.Lock()
	a.client, a.lease = client, grant.ID
	a.mu.Unlock()
	answers, err := client.KeepAlive(ctx, grant.ID)
	if err != nil {
		a.end(refused, time.Now(), "keep alive: "+err.Error())
		return
	}
	go a.watchDeadline(answers)
	session, err := concurrency.NewSession(client, concurrency.WithLease(grant.ID), concurrency.WithContext(ctx))
	if err != nil {
		a.end(refused, time.Now(), "session: "+err.Error())
		return
	}
	mutex := concurrency.NewMutex(session, lockName)

	if a.c.gate != nil {
		a.say(ready, time.Now(), 0, "")
		select {
		case <-a.c.gate:
		case <-ctx.Done():
			a.end(killed, time.Now(), "stopped")
			return
		}
	}
	a.say(asked, time.Now(), 0, "")
	err = a.lock(ctx, mutex)
	at := time.Now()
	if err != nil {
		a.end(refused, at, err.Error())
		return
	}
	if why := a.sessionEnded(session, at); why != "" {
		a.end(acquiredDead, at, why)
		return
	}
	if !a.say(acquired, at, mutex.Header().Revision, "") {
		return
	}
	a.hold(ctx, session, mutex)
}

// lock calls Lock, again on the same session when a call has run out of the
// time the client gives it, and returns what the last call has returned.
func (a *attempt) lock(ctx context.Context, mutex *concurrency.Mutex) error {
	tries := a.c.tries
	if len(tries) == 0 {
		tries = []time.Duration{0}
	}
	var err error
	for _, limit := range tries {
		var ranOut bool
		if ranOut, err = lockWithin(ctx, mutex, limit); !ranOut {
			return err
		}
		a.say(timedOut, time.Now(), 0, err.Error())
	}
	return err
}

// lockWithin calls Lock with the time given and tells whether the call
// has failed because the time ran out.
func lockWithin(ctx context.Context, mutex *concurrency.Mutex, limit time.Duration) (ranOut bool, err error) {
	if limit <= 0 {
		return false, mutex.Lock(ctx)
	}
	within, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	err = mutex.Lock(within)
	return err != nil && ctx.Err() == nil && errors.Is(within.Err(), context.DeadlineExceeded), err
}

// watchDeadline moves the deadline of the lease at every keep alive answer.
func (a *attempt) watchDeadline(answers <-chan *clientv3.LeaseKeepAliveResponse) {
	for answer := range answers {
		at := time.Now()
		if answer.TTL <= 0 {
			continue
		}
		a.deadline.Store(at.Add(time.Duration(answer.TTL) * time.Second).UnixNano())
		a.say(renewed, at, 0, "")
	}
}

// sessionEnded says why the client may not take the lock for its own at
// the moment, or nothing when it may.
func (a *attempt) sessionEnded(session *concurrency.Session, at time.Time) string {
	select {
	case <-session.Done():
		return "the session is done"
	default:
	}
	if !at.Before(time.Unix(0, a.deadline.Load())) {
		return "the deadline of the lease has passed"
	}
	return ""
}

// hold keeps the lock until the first reason to end the hold.
func (a *attempt) hold(ctx context.Context, session *concurrency.Session, mutex *concurrency.Mutex) {
	var enough <-chan time.Time
	if a.holdFor > 0 {
		enough = time.After(a.holdFor)
	}
	for {
		expiry := time.NewTimer(time.Until(time.Unix(0, a.deadline.Load())))
		select {
		case <-a.releasing:
		case <-enough:
		case <-ctx.Done():
			// killed, or stopped with the test: the same for the hold, and
			// a killed attempt has said so already
			expiry.Stop()
			a.end(killed, time.Now(), "stopped")
			return
		case <-session.Done():
			expiry.Stop()
			a.end(lost, time.Now(), "the session is done")
			return
		case at := <-expiry.C:
			if why := a.sessionEnded(session, at); why != "" {
				a.end(lost, at, why)
				return
			}
			// renewed since the timer was set
			continue
		}
		expiry.Stop()
		break
	}
	if !a.end(released, time.Now(), "") {
		return
	}
	a.giveUp(session, mutex)
}

// giveUp unlocks and closes the session, and says how Unlock went. The
// journal of the attempt is closed by then, so this goes past it.
func (a *attempt) giveUp(session *concurrency.Session, mutex *concurrency.Mutex) {
	ctx, cancel := context.WithTimeout(context.Background(), requestLimit)
	defer cancel()
	note := ""
	if err := mutex.Unlock(ctx); err != nil {
		note = err.Error()
	}
	a.c.s.journal.add(event{at: time.Now(), who: a.who, kind: unlocked, note: note})
	// the revoke of a lease that is gone already is not an error of the test
	_ = session.Close()
}
