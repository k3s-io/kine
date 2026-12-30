package server_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/k3s-io/kine/pkg/server"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

// askedLessor answers whether a lease exists with what it is given, and
// keeps the numbers it was asked about.
type askedLessor struct {
	server.Lessor
	exists bool
	err    error
	asked  []int64
}

func (l *askedLessor) Exists(_ context.Context, id int64) (bool, error) {
	l.asked = append(l.asked, id)
	return l.exists, l.err
}

// writtenBackend takes every write and counts them.
type writtenBackend struct {
	server.Backend
	writes int
}

func (b *writtenBackend) Create(context.Context, string, []byte, int64) (int64, error) {
	b.writes++
	return 1, nil
}

func (b *writtenBackend) Update(context.Context, string, []byte, int64, int64) (int64, *server.KeyValue, bool, error) {
	b.writes++
	return 2, nil, true, nil
}

// leasedWrites are the three ways a write under a lease comes in.
func leasedWrites(kv *server.KVServerBridge, lease int64) map[string]func(context.Context) error {
	put := &etcdserverpb.PutRequest{Key: []byte("/key"), Value: []byte("value"), Lease: lease}
	txn := func(ctx context.Context, revision int64) error {
		_, err := kv.Txn(ctx, &etcdserverpb.TxnRequest{
			Compare: []*etcdserverpb.Compare{{
				Target:      etcdserverpb.Compare_MOD,
				Result:      etcdserverpb.Compare_EQUAL,
				Key:         put.Key,
				TargetUnion: &etcdserverpb.Compare_ModRevision{ModRevision: revision},
			}},
			Success: []*etcdserverpb.RequestOp{{Request: &etcdserverpb.RequestOp_RequestPut{RequestPut: put}}},
		})
		return err
	}
	return map[string]func(context.Context) error{
		"put": func(ctx context.Context) error {
			_, err := kv.Put(ctx, put)
			return err
		},
		"create": func(ctx context.Context) error { return txn(ctx, 0) },
		"update": func(ctx context.Context) error { return txn(ctx, 7) },
	}
}

// A write under a lease number is written or refused by what the lessor
// says of the lease. An error of the lessor is the answer as it is: a
// storage that is down does not read as a lease that is not there. A legacy
// lease number is not a lease: the lessor is not asked, the write goes.
func TestWriteAsksLessorAboutLease(t *testing.T) {
	down := errors.New("storage is down")
	const granted = server.FirstLeaseID + 5
	cases := []struct {
		name       string
		lease      int64
		exists     bool
		err        error
		wantErr    error
		wantAsked  []int64
		wantWrites int
	}{
		{name: "the lease exists", lease: granted, exists: true, wantAsked: []int64{granted}, wantWrites: 1},
		{name: "the lease does not exist", lease: granted, wantErr: server.ErrLeaseNotFound, wantAsked: []int64{granted}},
		{name: "the lessor fails", lease: granted, err: down, wantErr: down, wantAsked: []int64{granted}},
		{name: "the lowest lease number", lease: server.FirstLeaseID, wantErr: server.ErrLeaseNotFound, wantAsked: []int64{server.FirstLeaseID}},
		{name: "the highest legacy lease number", lease: server.FirstLeaseID - 1, wantWrites: 1},
		{name: "no lease", lease: 0, wantWrites: 1},
	}
	for _, tc := range cases {
		for name := range leasedWrites(nil, 0) {
			t.Run(tc.name+"/"+name, func(t *testing.T) {
				lessor := &askedLessor{exists: tc.exists, err: tc.err}
				backend := &writtenBackend{}
				kv := server.New(backend, lessor, "", 0, "")

				err := leasedWrites(kv, tc.lease)[name](t.Context())
				if !errors.Is(err, tc.wantErr) {
					t.Errorf("error %v, want %v", err, tc.wantErr)
				}
				if !slices.Equal(lessor.asked, tc.wantAsked) {
					t.Errorf("the lessor was asked about %v, want %v", lessor.asked, tc.wantAsked)
				}
				if backend.writes != tc.wantWrites {
					t.Errorf("%d writes to the storage, want %d", backend.writes, tc.wantWrites)
				}
			})
		}
	}
}
