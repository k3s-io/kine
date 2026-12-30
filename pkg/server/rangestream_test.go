package server_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/drivers/memory"
	"github.com/k3s-io/kine/pkg/server"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc"
)

// recordingStream keeps every response sent by RangeStream.
type recordingStream struct {
	grpc.ServerStream
	ctx   context.Context
	resps []*etcdserverpb.RangeResponse
}

func (s *recordingStream) Context() context.Context { return s.ctx }

func (s *recordingStream) Send(r *etcdserverpb.RangeStreamResponse) error {
	s.resps = append(s.resps, r.RangeResponse)
	return nil
}

func TestRangeStreamBatches(t *testing.T) {
	ctx := t.Context()
	_, backend, err := memory.New(ctx, &sync.WaitGroup{}, &drivers.Config{})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 45 {
		if _, err := backend.Create(ctx, fmt.Sprintf("/test/%02d", i), []byte("value"), 0); err != nil {
			t.Fatal(err)
		}
	}
	kv := server.New(backend, nil, "memory", 0, "")

	tests := []struct {
		name    string
		limit   int64
		batches []int
		more    bool
	}{
		{"no limit", 0, []int{10, 20, 15}, false},
		{"limit on batch boundary", 30, []int{10, 20}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stream := &recordingStream{ctx: ctx}
			req := &etcdserverpb.RangeRequest{Key: []byte("/test/"), RangeEnd: []byte("/test0"), Limit: tt.limit}
			if err := kv.RangeStream(req, stream); err != nil {
				t.Fatal(err)
			}
			var batches []int
			for _, resp := range stream.resps {
				batches = append(batches, len(resp.Kvs))
			}
			if !slices.Equal(batches, tt.batches) {
				t.Errorf("expected batches %v, got %v", tt.batches, batches)
			}
			last := stream.resps[len(stream.resps)-1]
			if last.Header == nil || last.More != tt.more || last.Count != 45 {
				t.Errorf("unexpected final response: header=%v more=%v count=%d", last.Header, last.More, last.Count)
			}
		})
	}
}
