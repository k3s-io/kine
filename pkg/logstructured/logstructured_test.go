package logstructured

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/k3s-io/kine/pkg/broadcaster"
	"github.com/k3s-io/kine/pkg/server"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// unavailableLog is a Log whose broadcaster cannot start, as happens when the
// datastore is unreachable while the first watch is created.
type unavailableLog struct {
	Log
	broadcaster broadcaster.Broadcaster
}

func (u *unavailableLog) CurrentRevision(context.Context, bool) (int64, error) {
	return 1, nil
}

func (u *unavailableLog) Watch(ctx context.Context) <-chan server.EventBatch {
	return u.broadcaster.Watch(ctx, func() (chan server.EventBatch, error) {
		return nil, errors.New("database is unavailable")
	})
}

func TestWatchEndsWhenBroadcasterFailsToStart(t *testing.T) {
	l := New(&unavailableLog{})
	wr := l.Watch(t.Context(), 0)

	timeout := time.After(time.Second)
	for {
		select {
		case _, ok := <-wr.Eventc:
			if !ok {
				return
			}
		case <-timeout:
			t.Fatal("watch result channel was not closed after the broadcaster failed to start")
		}
	}
}

// createConflictLog models an append that wrote no row. A recreate may
// succeed at revision 11 while an unrelated write advances the log to 12.
type createConflictLog struct {
	Log
	events []*server.Event
}

func (l *createConflictLog) Append(ctx context.Context, event *server.Event) (int64, error) {
	if event.PrevKV.ModRevision == 10 {
		return l.CurrentRevision(ctx, false)
	}
	return 0, nil
}

func (l *createConflictLog) List(context.Context, string, string, int64, int64, bool, bool) (server.EventBatch, error) {
	return server.EventBatch{CurrentRev: 10, Events: l.events}, nil
}

func (l *createConflictLog) CurrentRevision(context.Context, bool) (int64, error) {
	return 12, nil
}

func TestCreateWithoutStoredKeyFails(t *testing.T) {
	l := New(&createConflictLog{})
	_, err := l.Create(t.Context(), "/key", []byte("value"), 0)
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("create with no stored key returned %v, want Unavailable", err)
	}
}

func TestRecreateReturnsLatestRevision(t *testing.T) {
	l := New(&createConflictLog{events: []*server.Event{{
		Delete: true,
		KV:     &server.KeyValue{Key: "/key", ModRevision: 10},
	}}})
	rev, err := l.Create(t.Context(), "/key", []byte("value"), 0)
	if err != nil || rev != 12 {
		t.Fatalf("recreate returned revision %d, error %v; want revision 12", rev, err)
	}
}

// staleCacheLog models a create that conflicts with a row from another kine
// server. The conflict is at revision 13, but the server's current revision is 14.
type staleCacheLog struct {
	Log
	event *server.Event
}

func (l *staleCacheLog) Append(context.Context, *server.Event) (int64, error) {
	return 0, nil
}

func (l *staleCacheLog) List(context.Context, string, string, int64, int64, bool, bool) (server.EventBatch, error) {
	return server.EventBatch{CurrentRev: 13, Events: []*server.Event{l.event}}, nil
}

func (l *staleCacheLog) CurrentRevision(context.Context, bool) (int64, error) {
	return 14, nil
}

func TestCreateConflictReturnsReadRevision(t *testing.T) {
	for name, deleted := range map[string]bool{"existing key": false, "failed recreate": true} {
		t.Run(name, func(t *testing.T) {
			l := New(&staleCacheLog{event: &server.Event{
				Delete: deleted,
				KV:     &server.KeyValue{Key: "/key", ModRevision: 13},
			}})
			rev, err := l.Create(t.Context(), "/key", []byte("value"), 0)
			if err != server.ErrKeyExists || rev != 14 {
				t.Fatalf("create returned revision %d, error %v; want revision 14, ErrKeyExists", rev, err)
			}
		})
	}
}
