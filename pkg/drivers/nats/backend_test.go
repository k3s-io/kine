package nats

import (
	"context"
	"fmt"
	"io"
	"math"
	"os"
	"sync"
	"testing"
	"time"

	kserver "github.com/k3s-io/kine/pkg/server"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats-server/v2/test"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/sirupsen/logrus"
)

func setupBackend(ctx context.Context, wg *sync.WaitGroup, t *testing.T) (*server.Server, *nats.Conn, *Backend) {
	ns := test.RunServer(&server.Options{
		Port:      -1,
		JetStream: true,
		StoreDir:  t.TempDir(),
	})

	nc, err := nats.Connect(ns.ClientURL())
	noErr(t, err)

	js, err := jetstream.New(nc)
	noErr(t, err)

	bkt, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:  "kine",
		History: 10,
	})
	noErr(t, err)

	l := logrus.New()
	l.SetOutput(t.Output())
	t.Cleanup(func() {
		l.SetOutput(io.Discard)
	})

	b := Backend{
		l: l,
	}

	ekv := NewKeyValue("local", wg, bkt, js, 10, b.Delete)

	b.kv = ekv

	err = b.Start(ctx)
	noErr(t, err)

	return ns, nc, &b
}

func TestBackend_Create(t *testing.T) {
	logrus.SetLevel(logrus.TraceLevel)
	logrus.SetOutput(t.Output())

	ctx, cancel := context.WithCancel(t.Context())
	wg := &sync.WaitGroup{}

	defer func() {
		cancel()
		wg.Wait()
	}()

	ns, nc, b := setupBackend(ctx, wg, t)
	defer ns.Shutdown()
	defer nc.Drain()
	defer os.RemoveAll(ns.StoreDir())

	prefix := func(key string) string {
		return "/test" + key
	}

	baseRev, err := b.CurrentRevision(ctx)
	noErr(t, err)

	// Create a key.
	rev, err := b.Create(ctx, prefix("/a"), nil, 0)
	noErr(t, err)
	expEqual(t, baseRev+1, rev)

	// Attempt to create again.
	_, err = b.Create(ctx, prefix("/a"), nil, 0)
	expEqualErr(t, err, kserver.ErrKeyExists)

	rev, err = b.Create(ctx, prefix("/a/b"), nil, 0)
	noErr(t, err)
	expEqual(t, baseRev+2, rev)

	rev, err = b.Create(ctx, prefix("/a/b/c"), nil, 0)
	noErr(t, err)
	expEqual(t, baseRev+3, rev)

	// Create with lease.
	rev, err = b.Create(ctx, prefix("/b"), nil, 1)
	noErr(t, err)
	expEqual(t, baseRev+4, rev)

	srev, count, err := b.Count(ctx, prefix("/"), prefix("0"), 0)
	noErr(t, err)
	expEqual(t, baseRev+4, srev)
	expEqual(t, 4, count)

	time.Sleep(time.Second * 2)

	// An expiry delete writes one DEL marker.
	currRev, err := b.CurrentRevision(ctx)
	noErr(t, err)
	expEqual(t, baseRev+5, currRev)

	srev, count, err = b.Count(ctx, prefix("/"), prefix("0"), 0)
	noErr(t, err)
	expEqual(t, baseRev+5, srev)
	expEqual(t, 3, count)

	rev, err = b.Create(ctx, prefix("/b"), nil, 0)
	noErr(t, err)
	expEqual(t, baseRev+6, rev)

	srev, count, err = b.Count(ctx, prefix("/"), prefix("0"), 0)
	noErr(t, err)
	expEqual(t, baseRev+6, srev)
	expEqual(t, 4, count)
}

func TestBackend_Get(t *testing.T) {
	logrus.SetLevel(logrus.TraceLevel)
	logrus.SetOutput(t.Output())

	ctx, cancel := context.WithCancel(t.Context())
	wg := &sync.WaitGroup{}

	defer func() {
		cancel()
		wg.Wait()
	}()

	ns, nc, b := setupBackend(ctx, wg, t)
	defer ns.Shutdown()
	defer nc.Drain()
	defer os.RemoveAll(ns.StoreDir())

	prefix := func(key string) string {
		return "/test" + key
	}

	baseRev, err := b.CurrentRevision(ctx)
	noErr(t, err)

	// Create with lease.
	_, err = b.Create(ctx, prefix("/a"), []byte("b"), 1)
	noErr(t, err)

	srev, ent, err := b.Get(ctx, prefix("/a"), 0, false)
	noErr(t, err)
	expEqual(t, baseRev+1, srev)
	expEqual(t, prefix("/a"), ent.Key)
	expEqual(t, "b", string(ent.Value))
	expEqual(t, 1, ent.Lease)
	expEqual(t, baseRev+1, ent.ModRevision)
	expEqual(t, baseRev+1, ent.CreateRevision)

	time.Sleep(time.Second * 2)

	// Latest is gone.
	_, _, err = b.Get(ctx, prefix("/a"), 0, false)
	expEqualErr(t, nil, err)

	// Get at a revision will fail also.
	_, _, err = b.Get(ctx, prefix("/a"), 1, false)
	expEqualErr(t, nil, err)

	// Get at later revision, does not exist.
	_, _, err = b.Get(ctx, prefix("/a"), 20, false)
	expEqualErr(t, kserver.ErrFutureRev, err)

	// Create it again and update it.
	rev, err := b.Create(ctx, prefix("/a"), []byte("c"), 0)
	noErr(t, err)
	expEqual(t, baseRev+3, rev)

	_, _, _, err = b.Update(ctx, prefix("/a"), []byte("d"), rev, 0)
	noErr(t, err)

	// Get at prior version.
	rev, ent, err = b.Get(ctx, prefix("/a"), rev, false)
	noErr(t, err)
	expEqual(t, baseRev+4, rev) // Should be the latest revision
	expEqual(t, prefix("/a"), ent.Key)
	expEqual(t, "c", string(ent.Value))
	expEqual(t, 0, ent.Lease)
	expEqual(t, rev, ent.ModRevision+1)
	expEqual(t, rev, ent.CreateRevision+1)

	rev, ent, err = b.Get(ctx, prefix("/a"), 0, false)
	noErr(t, err)
	expEqual(t, baseRev+4, rev) // Should be the latest revision
	expEqual(t, "d", string(ent.Value))
}

func TestBackend_Update(t *testing.T) {
	logrus.SetLevel(logrus.TraceLevel)
	logrus.SetOutput(t.Output())

	ctx, cancel := context.WithCancel(t.Context())
	wg := &sync.WaitGroup{}

	defer func() {
		cancel()
		wg.Wait()
	}()

	ns, nc, b := setupBackend(ctx, wg, t)
	defer ns.Shutdown()
	defer nc.Drain()
	defer os.RemoveAll(ns.StoreDir())

	prefix := func(key string) string {
		return "/test" + key
	}

	baseRev, err := b.CurrentRevision(ctx)
	noErr(t, err)

	// Create with lease.
	rev, err := b.Create(ctx, prefix("/a"), []byte("b"), 1)
	noErr(t, err)
	expEqual(t, baseRev+1, rev)

	rev, ent, ok, err := b.Update(ctx, prefix("/a"), []byte("c"), rev, 0)
	noErr(t, err)
	expEqual(t, baseRev+2, rev)
	expEqual(t, true, ok)
	expEqual(t, prefix("/a"), ent.Key)
	expEqual(t, "c", string(ent.Value))
	expEqual(t, 0, ent.Lease)
	expEqual(t, baseRev+2, ent.ModRevision)
	expEqual(t, baseRev+1, ent.CreateRevision)

	rev, ent, ok, err = b.Update(ctx, prefix("/a"), []byte("d"), rev, 1)
	noErr(t, err)
	expEqual(t, baseRev+3, rev)
	expEqual(t, true, ok)
	expEqual(t, prefix("/a"), ent.Key)
	expEqual(t, "d", string(ent.Value))
	expEqual(t, 1, ent.Lease)
	expEqual(t, baseRev+3, ent.ModRevision)
	expEqual(t, baseRev+1, ent.CreateRevision)

	// Update with wrong revision.
	rev, _, ok, err = b.Update(ctx, "/a", []byte("e"), 2, 1)
	noErr(t, err)
	expEqual(t, baseRev+3, rev)
	expEqual(t, false, ok)
}

func TestBackend_Delete(t *testing.T) {
	logrus.SetLevel(logrus.TraceLevel)
	logrus.SetOutput(t.Output())

	ctx, cancel := context.WithCancel(t.Context())
	wg := &sync.WaitGroup{}

	defer func() {
		cancel()
		wg.Wait()
	}()

	ns, nc, b := setupBackend(ctx, wg, t)
	defer ns.Shutdown()
	defer nc.Drain()
	defer os.RemoveAll(ns.StoreDir())

	prefix := func(key string) string {
		return "/test" + key
	}

	baseRev, err := b.CurrentRevision(ctx)
	noErr(t, err)

	// Create with lease.
	rev, err := b.Create(ctx, prefix("/a"), []byte("b"), 1)
	noErr(t, err)
	expEqual(t, baseRev+1, rev)

	rev, ent, ok, err := b.Delete(ctx, prefix("/a"), baseRev+1)
	noErr(t, err)
	expEqual(t, baseRev+2, rev)
	expEqual(t, true, ok)
	expEqual(t, prefix("/a"), ent.Key)
	expEqual(t, "b", string(ent.Value))
	expEqual(t, 1, ent.Lease)
	expEqual(t, baseRev+1, ent.ModRevision)
	expEqual(t, baseRev+1, ent.CreateRevision)

	// Create again.
	rev, err = b.Create(ctx, prefix("/a"), []byte("b"), 0)
	noErr(t, err)
	expEqual(t, baseRev+3, rev)

	// Fail to delete since the revision is not the same.
	rev, _, ok, err = b.Delete(ctx, prefix("/a"), baseRev+1)
	noErr(t, err)
	expEqual(t, baseRev+3, rev)
	expEqual(t, false, ok)

	// No revision, will delete the latest.
	rev, _, ok, err = b.Delete(ctx, prefix("/a"), 0)
	noErr(t, err)
	expEqual(t, baseRev+4, rev)
	expEqual(t, true, ok)
}

func TestBackend_StaleBtree(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	wg := &sync.WaitGroup{}

	defer func() {
		cancel()
		wg.Wait()
	}()

	ns, nc, b := setupBackend(ctx, wg, t)
	defer ns.Shutdown()
	defer nc.Drain()

	// stale shares the bucket but never starts a btree watcher and is updated directly
	stale := &Backend{l: b.l, kv: NewKeyValue("stale", wg, b.kv.nkv, b.kv.js, 10, nil)}
	stale.kv.lastSeq.Store(math.MaxInt64)

	rev, err := b.Create(ctx, "/a", []byte("b"), 0)
	noErr(t, err)

	// The stale btree does not know the key but it exists in the stream.
	_, err = stale.Create(ctx, "/a", []byte("c"), 0)
	expEqualErr(t, kserver.ErrKeyExists, err)

	// The stale btree still holds the live Put, but the key is deleted.
	stale.kv.bt.Set("/a", []*seqOp{{seq: uint64(rev), op: jetstream.KeyValuePut}})
	drev, _, ok, err := b.Delete(ctx, "/a", rev)
	noErr(t, err)
	expEqual(t, true, ok)

	_, _, ok, err = stale.Delete(ctx, "/a", 0)
	noErr(t, err)
	expEqual(t, false, ok)

	rev, err = stale.Create(ctx, "/a", []byte("c"), 0)
	noErr(t, err)
	expEqual(t, drev+1, rev)
}

func TestBackend_WatchDelete(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	wg := &sync.WaitGroup{}

	defer func() {
		cancel()
		wg.Wait()
	}()

	ns, nc, b := setupBackend(ctx, wg, t)
	defer ns.Shutdown()
	defer nc.Drain()

	baseRev, err := b.CurrentRevision(ctx)
	noErr(t, err)

	rev, err := b.Create(ctx, "/a", []byte("b"), 0)
	noErr(t, err)
	drev, _, ok, err := b.Delete(ctx, "/a", rev)
	noErr(t, err)
	expEqual(t, true, ok)

	// Older versions deleted with a tombstone followed by a DEL marker.
	rev, err = b.Create(ctx, "/b", []byte("c"), 0)
	noErr(t, err)
	data, err := (&natsData{Delete: true, KV: &kserver.KeyValue{Key: "/b"}}).Encode()
	noErr(t, err)
	trev, err := b.kv.Update(ctx, "/b", data, uint64(rev))
	noErr(t, err)
	_, err = b.kv.Delete(ctx, "/b", trev)
	noErr(t, err)

	// The last entry is a DEL marker without an event, so after must stop at
	// the current revision instead of waiting for another write.
	actx, acancel := context.WithTimeout(ctx, 5*time.Second)
	defer acancel()
	batch, err := b.after(actx, baseRev)
	noErr(t, err)

	evs := batch.Events
	expEqual(t, 4, len(evs))
	expEqual(t, true, evs[1].Delete)
	expEqual(t, "/a", evs[1].KV.Key)
	expEqual(t, drev, evs[1].KV.ModRevision)
	expEqual(t, "b", string(evs[1].PrevKV.Value))
	expEqual(t, true, evs[3].Delete)
	expEqual(t, "/b", evs[3].KV.Key)
	expEqual(t, int64(trev), evs[3].KV.ModRevision)
}

func TestBackend_WatchConsumerReset(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	wg := &sync.WaitGroup{}

	defer func() {
		cancel()
		wg.Wait()
	}()

	ns, nc, b := setupBackend(ctx, wg, t)
	defer ns.Shutdown()
	defer nc.Drain()

	wr := b.Watch(ctx, 0)
	<-wr.Eventc

	next := func() []string {
		t.Helper()
		for {
			select {
			case batch := <-wr.Eventc:
				if len(batch.Events) == 0 {
					continue
				}
				var keys []string
				for _, e := range batch.Events {
					keys = append(keys, e.KV.Key)
				}
				return keys
			case <-time.After(10 * time.Second):
				t.Fatal("timed out waiting for watch event")
				return nil
			}
		}
	}

	_, err := b.Create(ctx, "/a", []byte("a"), 0)
	noErr(t, err)
	expEqual(t, "[/a]", fmt.Sprint(next()))

	// Deleting the consumers makes the ordered consumers report an error and
	// recreate themselves, as after a server restart or leader change.
	str, err := b.kv.js.Stream(ctx, "KV_kine")
	noErr(t, err)
	names := str.ConsumerNames(ctx)
	for name := range names.Name() {
		noErr(t, str.DeleteConsumer(ctx, name))
	}
	noErr(t, names.Err())
	time.Sleep(time.Second)

	_, err = b.Create(ctx, "/b", []byte("b"), 0)
	noErr(t, err)
	expEqual(t, "[/b]", fmt.Sprint(next()))
}

func TestBackend_List(t *testing.T) {
	logrus.SetLevel(logrus.TraceLevel)
	logrus.SetOutput(t.Output())

	ctx, cancel := context.WithCancel(t.Context())
	wg := &sync.WaitGroup{}

	defer func() {
		cancel()
		wg.Wait()
	}()

	ns, nc, b := setupBackend(ctx, wg, t)
	defer ns.Shutdown()
	defer nc.Drain()
	defer os.RemoveAll(ns.StoreDir())

	prefix := func(key string) string {
		return "/test" + key
	}

	baseRev, err := b.CurrentRevision(ctx)
	noErr(t, err)

	// Create a key.
	_, _ = b.Create(ctx, prefix("/a/b/c"), nil, 0)
	_, _ = b.Create(ctx, prefix("/a"), nil, 0)
	_, _ = b.Create(ctx, prefix("/b"), nil, 0)
	_, _ = b.Create(ctx, prefix("/a/b"), nil, 0)
	_, _ = b.Create(ctx, prefix("/c"), nil, 0)
	_, _ = b.Create(ctx, prefix("/d/a"), nil, 0)
	_, _ = b.Create(ctx, prefix("/d/b"), nil, 0)

	// List the keys.
	rev, ents, err := b.List(ctx, prefix("/"), prefix("0"), 0, 0, false)
	noErr(t, err)
	expEqual(t, baseRev+7, rev)
	expEqual(t, 7, len(ents))
	expSortedKeys(t, ents)

	// List the keys with prefix.
	rev, ents, err = b.List(ctx, prefix("/a"), prefix("/b"), 0, 0, false)
	noErr(t, err)
	expEqual(t, baseRev+7, rev)
	expEqual(t, 3, len(ents))
	expSortedKeys(t, ents)

	// List the keys >= start key.
	rev, ents, err = b.List(ctx, prefix("/b"), prefix("0"), 0, 0, false)
	noErr(t, err)
	expEqual(t, baseRev+7, rev)
	expEqual(t, 4, len(ents))
	expSortedKeys(t, ents)

	// List the keys up to a revision.
	rev, ents, err = b.List(ctx, prefix("/"), prefix("0"), 0, baseRev+3, false)
	noErr(t, err)
	expEqual(t, baseRev+7, rev)
	expEqual(t, 3, len(ents))
	expSortedKeys(t, ents)
	expEqualKeys(t, []string{prefix("/a"), prefix("/a/b/c"), prefix("/b")}, ents)

	// List the keys with a limit.
	rev, ents, err = b.List(ctx, prefix("/"), prefix("0"), 4, 0, false)
	noErr(t, err)
	expEqual(t, baseRev+7, rev)
	expEqual(t, 4, len(ents)) // expect the requested amount
	expSortedKeys(t, ents)
	expEqualKeys(t, []string{prefix("/a"), prefix("/a/b"), prefix("/a/b/c"), prefix("/b")}, ents)

	// List the keys with a limit after some start key.
	rev, ents, err = b.List(ctx, prefix("/b"), prefix("0"), 2, 0, false)
	noErr(t, err)
	expEqual(t, baseRev+7, rev)
	expEqual(t, 2, len(ents))
	expSortedKeys(t, ents)
	expEqualKeys(t, []string{prefix("/b"), prefix("/c")}, ents)

	// List the keys after some start key with slash prefix
	rev, ents, err = b.List(ctx, prefix("/c"), prefix("0"), 0, 0, false)
	noErr(t, err)
	expEqual(t, baseRev+7, rev)
	expEqual(t, 3, len(ents))
	expSortedKeys(t, ents)
	expEqualKeys(t, []string{prefix("/c"), prefix("/d/a"), prefix("/d/b")}, ents)
}
