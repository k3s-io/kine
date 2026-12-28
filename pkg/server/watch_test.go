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
	if err := server.New(b, "", time.Hour, "").Watch(stream); err != io.EOF {
		t.Fatal(err)
	}

	if e := shared[:2][1]; e != nil {
		t.Fatalf("shared array: got %+v, want nil", e.KV)
	}
}

type lateBackend struct {
	server.Backend
	events chan server.EventBatch
}

func (b *lateBackend) Watch(ctx context.Context, revision int64) server.WatchResult {
	return server.WatchResult{Eventc: b.events}
}

// cancelStream requests a single watch and cancels it once it is created.
type cancelStream struct {
	etcdserverpb.Watch_WatchServer
	ctx      context.Context
	id       chan int64
	onCancel func()
	requests int
	canceled bool
	late     int
}

func (s *cancelStream) Context() context.Context { return s.ctx }

func (s *cancelStream) Recv() (*etcdserverpb.WatchRequest, error) {
	s.requests++
	switch s.requests {
	case 1:
		return &etcdserverpb.WatchRequest{RequestUnion: &etcdserverpb.WatchRequest_CreateRequest{
			CreateRequest: &etcdserverpb.WatchCreateRequest{Key: []byte("/a")},
		}}, nil
	case 2:
		return &etcdserverpb.WatchRequest{RequestUnion: &etcdserverpb.WatchRequest_CancelRequest{
			CancelRequest: &etcdserverpb.WatchCancelRequest{WatchId: <-s.id},
		}}, nil
	}
	return nil, io.EOF
}

func (s *cancelStream) Send(r *etcdserverpb.WatchResponse) error {
	switch {
	case r.Created:
		s.id <- r.WatchId
	case r.Canceled:
		s.canceled = true
		s.onCancel()
	case s.canceled:
		s.late++
	}
	return nil
}

// TestWatchSendsNothingAfterCancel verifies that events which arrive after the
// cancel response are not sent.
func TestWatchSendsNothingAfterCancel(t *testing.T) {
	b := &lateBackend{events: make(chan server.EventBatch, 1)}
	stream := &cancelStream{ctx: t.Context(), id: make(chan int64, 1), onCancel: func() {
		// Deliver events to the watch loop after the cancel response.
		b.events <- server.EventBatch{CurrentRev: 1, Events: []*server.Event{
			{Create: true, KV: &server.KeyValue{Key: "/a", ModRevision: 1}},
		}}
		close(b.events)
	}}
	if err := server.New(b, "", time.Hour, "").Watch(stream); err != io.EOF {
		t.Fatal(err)
	}

	if !stream.canceled || stream.late != 0 {
		t.Fatalf("canceled=%v, got %d responses after it, want 0", stream.canceled, stream.late)
	}
}
