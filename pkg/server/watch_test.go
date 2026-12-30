package server_test

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/k3s-io/kine/pkg/server"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

type watchBackend struct {
	server.Backend
	events chan server.EventBatch
}

func (b *watchBackend) Watch(ctx context.Context, revision int64) server.WatchResult {
	context.AfterFunc(ctx, func() { close(b.events) })
	return server.WatchResult{Eventc: b.events}
}

// watchStream requests a single watch and ends after the first events.
type watchStream struct {
	etcdserverpb.Watch_WatchServer
	ctx     context.Context
	created bool
	done    chan struct{}
}

func (s *watchStream) Context() context.Context { return s.ctx }

func (s *watchStream) Recv() (*etcdserverpb.WatchRequest, error) {
	if s.created {
		<-s.done
		return nil, io.EOF
	}
	s.created = true
	return &etcdserverpb.WatchRequest{RequestUnion: &etcdserverpb.WatchRequest_CreateRequest{
		CreateRequest: &etcdserverpb.WatchCreateRequest{Key: []byte("/a")},
	}}, nil
}

func (s *watchStream) Send(r *etcdserverpb.WatchResponse) error {
	if len(r.Events) > 0 {
		close(s.done)
	}
	return nil
}

// TestWatchDoesNotAppendToSharedBatch verifies that a watch which joins queued
// batches does not write into the events of the first one.
func TestWatchDoesNotAppendToSharedBatch(t *testing.T) {
	event := func(rev int64) *server.Event {
		return &server.Event{Create: true, KV: &server.KeyValue{Key: "/a", ModRevision: rev}}
	}
	shared := make([]*server.Event, 1, 2)
	shared[0] = event(1)

	b := &watchBackend{events: make(chan server.EventBatch, 2)}
	b.events <- server.EventBatch{CurrentRev: 1, Events: shared}
	b.events <- server.EventBatch{CurrentRev: 2, Events: []*server.Event{event(2)}}

	stream := &watchStream{ctx: t.Context(), done: make(chan struct{})}
	if err := server.New(b, nil, "", time.Hour, "").Watch(stream); err != io.EOF {
		t.Fatal(err)
	}

	if e := shared[:2][1]; e != nil {
		t.Fatalf("shared array: got %+v, want nil", e.KV)
	}
}
