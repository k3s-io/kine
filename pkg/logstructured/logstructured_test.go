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

func (u *unavailableLog) CurrentRevision(context.Context) (int64, error) {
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

func (l *createConflictLog) Append(_ context.Context, event *server.Event) (int64, error) {
	if event.PrevKV.ModRevision == 10 {
		return 11, nil
	}
	return 0, nil
}

func (l *createConflictLog) List(context.Context, string, string, int64, int64, bool, bool) (server.EventBatch, error) {
	return server.EventBatch{CurrentRev: 10, Events: l.events}, nil
}

func (l *createConflictLog) CurrentRevision(context.Context) (int64, error) {
	return 12, nil
}

func TestCreateWithoutStoredKeyFails(t *testing.T) {
	l := New(&createConflictLog{})
	_, err := l.Create(t.Context(), "/key", []byte("value"), 0)
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("create with no stored key returned %v, want Unavailable", err)
	}
}

func TestRecreateReturnsAppendRevision(t *testing.T) {
	l := New(&createConflictLog{events: []*server.Event{{
		Delete: true,
		KV:     &server.KeyValue{Key: "/key", ModRevision: 10},
	}}})
	rev, err := l.Create(t.Context(), "/key", []byte("value"), 0)
	if err != nil || rev != 11 {
		t.Fatalf("recreate returned revision %d, error %v; want revision 11", rev, err)
	}
}
