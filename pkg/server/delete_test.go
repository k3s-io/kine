package server_test

import (
	"context"
	"errors"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/drivers/memory"
	"github.com/k3s-io/kine/pkg/server"
	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// overtakenBackend lets another client update the key between the read and the
// write of the first deletes. SQL backends then report the key as not deleted
// and return its present value.
type overtakenBackend struct {
	server.Backend
	races int
	calls int
}

func (b *overtakenBackend) Delete(ctx context.Context, key string, revision int64) (int64, *server.KeyValue, bool, error) {
	b.calls++
	if b.races > 0 {
		b.races--
		_, kv, err := b.Get(ctx, key, 0, false)
		if err != nil {
			return 0, nil, false, err
		}
		rev, kv, _, err := b.Update(ctx, key, []byte("newer"), kv.ModRevision, 0)
		return rev, kv, false, err
	}
	return b.Backend.Delete(ctx, key, revision)
}

// A plain delete has no condition: a key updated while it is being deleted is
// still deleted, and never reported as missing.
func TestDeleteRangeOvertakenByUpdate(t *testing.T) {
	ctx := t.Context()
	_, mem, err := memory.New(ctx, &sync.WaitGroup{}, &drivers.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mem.Create(ctx, "/a", []byte("old"), 0); err != nil {
		t.Fatal(err)
	}
	kv := server.New(&overtakenBackend{Backend: mem, races: 2}, nil, "memory", 0, "")

	resp, err := kv.DeleteRange(ctx, &etcdserverpb.DeleteRangeRequest{Key: []byte("/a")})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Deleted != 1 {
		t.Errorf("deleted = %d, want 1", resp.Deleted)
	}
	if _, left, err := mem.Get(ctx, "/a", 0, false); err != nil || left != nil {
		t.Errorf("after the delete: key %v, error %v, want no key", left, err)
	}
}

// A client that has gone away gets no key deleted for it.
func TestDeleteRangeCancelled(t *testing.T) {
	_, mem, err := memory.New(t.Context(), &sync.WaitGroup{}, &drivers.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mem.Create(t.Context(), "/a", []byte("old"), 0); err != nil {
		t.Fatal(err)
	}
	backend := &overtakenBackend{Backend: mem}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	resp, err := server.New(backend, nil, "memory", 0, "").DeleteRange(ctx, &etcdserverpb.DeleteRangeRequest{Key: []byte("/a")})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("response %v, error %v, want %v", resp, err, context.Canceled)
	}
	if backend.calls != 0 {
		t.Errorf("%d deletes sent to the backend, want none", backend.calls)
	}
}

// A key that is overtaken by an update every time is given up after ten
// attempts with an error the client may retry on.
func TestDeleteRangeEndlessContention(t *testing.T) {
	_, mem, err := memory.New(t.Context(), &sync.WaitGroup{}, &drivers.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mem.Create(t.Context(), "/a", []byte("old"), 0); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	backend := &overtakenBackend{Backend: mem, races: math.MaxInt}

	resp, err := server.New(backend, nil, "memory", 0, "").DeleteRange(ctx, &etcdserverpb.DeleteRangeRequest{Key: []byte("/a")})
	if status.Code(err) != codes.Unavailable {
		t.Errorf("response %v, error %v, want code %s", resp, err, codes.Unavailable)
	}
	if backend.calls != 10 {
		t.Errorf("%d attempts, want 10", backend.calls)
	}
}

// A delete without a key is an error of the client: it is refused, and nothing
// is logged as an error of the server.
func TestDeleteRangeEmptyKeyNotLogged(t *testing.T) {
	logged := logrustest.NewGlobal()
	t.Cleanup(func() { logrus.StandardLogger().ReplaceHooks(logrus.LevelHooks{}) })

	// no backend: a request that is let through panics
	kv := server.New(nil, nil, "", 0, "")
	for name, end := range map[string]string{"one key": "", "range": "/a0"} {
		if _, err := kv.DeleteRange(t.Context(), &etcdserverpb.DeleteRangeRequest{RangeEnd: []byte(end)}); !errors.Is(err, rpctypes.ErrGRPCEmptyKey) {
			t.Errorf("%s: error = %v, want %v", name, err, rpctypes.ErrGRPCEmptyKey)
		}
	}
	if entry := logged.LastEntry(); entry != nil {
		t.Errorf("logged %s %q, want nothing", entry.Level, entry.Message)
	}
}

// Only a single key can be deleted: a range is refused as before.
func TestDeleteRangeOfKeysRefused(t *testing.T) {
	// no backend: a request that is let through panics
	kv := server.New(nil, nil, "", 0, "")

	_, err := kv.DeleteRange(t.Context(), &etcdserverpb.DeleteRangeRequest{Key: []byte("/a/"), RangeEnd: []byte("/a0")})
	if want := status.Error(codes.Unimplemented, "delete is not implemented by kine"); !errors.Is(err, want) {
		t.Errorf("error = %v, want %v", err, want)
	}
}
