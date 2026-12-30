package ttl

import (
	"context"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/k3s-io/kine/pkg/server"
)

// leasedBackend lists the keys it is given, hands out the events the test
// sends, and keeps the keys it was asked to delete.
type leasedBackend struct {
	server.Backend

	listed []*server.KeyValue
	events chan server.EventBatch

	mu      sync.Mutex
	deleted []string
}

func (b *leasedBackend) List(context.Context, string, string, int64, int64, bool) (int64, []*server.KeyValue, error) {
	return 10, b.listed, nil
}

func (b *leasedBackend) Watch(context.Context, int64) server.WatchResult {
	return server.WatchResult{Eventc: b.events, Errorc: make(chan error)}
}

func (b *leasedBackend) Delete(_ context.Context, key string, _ int64) (int64, *server.KeyValue, bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.deleted = append(b.deleted, key)
	return 0, nil, true, nil
}

func (b *leasedBackend) deletedKeys() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Sorted(slices.Values(b.deleted))
}

// queuedHook keeps the trace messages Run writes for every key it queues.
type queuedHook struct {
	mu       sync.Mutex
	messages []string
}

func (h *queuedHook) Levels() []logrus.Level { return []logrus.Level{logrus.TraceLevel} }

func (h *queuedHook) Fire(e *logrus.Entry) error {
	if strings.HasPrefix(e.Message, "TTL seed") || strings.HasPrefix(e.Message, "TTL set") {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.messages = append(h.messages, e.Message)
	}
	return nil
}

func (h *queuedHook) queued() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Sorted(slices.Values(h.messages))
}

// TestRunIgnoresRealLeaseIDs verifies that a key written with the number of
// a lease kept by a Lessor is left to that Lessor: neither the initial list
// nor an event queues it, while the keys written with a time to live next to
// it are queued and deleted when theirs is over. The number of such a lease
// read as a time to live is 34 years or more: the test does not wait that
// long, it reads what Run says it queues. It hooks the global logger: tests
// of this package must not run in parallel.
func TestRunIgnoresRealLeaseIDs(t *testing.T) {
	logger := logrus.StandardLogger()
	level, out, hooks := logger.GetLevel(), logger.Out, logger.ReplaceHooks(logrus.LevelHooks{})
	defer func() {
		logger.ReplaceHooks(hooks)
		logger.SetOutput(out)
		logger.SetLevel(level)
	}()
	logger.SetLevel(logrus.TraceLevel)
	logger.SetOutput(io.Discard)
	hook := &queuedHook{}
	logger.AddHook(hook)

	synctest.Test(t, func(t *testing.T) {
		b := &leasedBackend{
			listed: []*server.KeyValue{
				{Key: "/listed/ttl", ModRevision: 1, Lease: 5},
				{Key: "/listed/lease", ModRevision: 2, Lease: server.FirstLeaseID},
				{Key: "/listed/highest-lease", ModRevision: 3, Lease: 1<<31 - 1},
			},
			events: make(chan server.EventBatch),
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			Run(ctx, b)
		}()

		b.events <- server.EventBatch{Events: []*server.Event{
			{Create: true, KV: &server.KeyValue{Key: "/event/ttl", ModRevision: 11, Lease: 5}},
			{Create: true, KV: &server.KeyValue{Key: "/event/highest-ttl", ModRevision: 12, Lease: server.FirstLeaseID - 1}},
			{Create: true, KV: &server.KeyValue{Key: "/event/lease", ModRevision: 13, Lease: server.FirstLeaseID}},
		}}

		time.Sleep(6 * time.Second)
		synctest.Wait()
		wantQueued := []string{
			"TTL seed key=/listed/ttl modRev=1 ttl=5s",
			"TTL set key=/event/highest-ttl modRev=12 ttl=298261h37m3s",
			"TTL set key=/event/ttl modRev=11 ttl=5s",
		}
		if got := hook.queued(); !slices.Equal(got, wantQueued) {
			t.Errorf("queued:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(wantQueued, "\n"))
		}
		if got, want := b.deletedKeys(), []string{"/event/ttl", "/listed/ttl"}; !slices.Equal(got, want) {
			t.Errorf("deleted after 6 seconds: %q, want %q", got, want)
		}

		cancel()
		<-done
	})
}
