package server_test

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/k3s-io/kine/pkg/server"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc"
)

// fakeLessor answers with what it is given.
type fakeLessor struct {
	id, ttl int64
	// asked is the time to live of the last grant.
	asked  int64
	exists bool
	err    error
}

func (l *fakeLessor) Grant(_ context.Context, ttl int64) (int64, error) {
	l.asked = ttl
	return l.id, l.err
}
func (l *fakeLessor) Renew(context.Context, int64) (int64, error) { return l.ttl, l.err }
func (l *fakeLessor) Revoke(context.Context, int64) error         { return l.err }
func (l *fakeLessor) Exists(context.Context, int64) (bool, error) { return l.exists, l.err }

// keepAliveStream gives out its requests, then ends, and keeps the answers.
type keepAliveStream struct {
	grpc.ServerStream
	ctx      context.Context
	requests []*etcdserverpb.LeaseKeepAliveRequest
	answers  []*etcdserverpb.LeaseKeepAliveResponse
}

func (s *keepAliveStream) Context() context.Context { return s.ctx }

func (s *keepAliveStream) Recv() (*etcdserverpb.LeaseKeepAliveRequest, error) {
	if len(s.requests) == 0 {
		return nil, io.EOF
	}
	req := s.requests[0]
	s.requests = s.requests[1:]
	return req, nil
}

func (s *keepAliveStream) Send(resp *etcdserverpb.LeaseKeepAliveResponse) error {
	s.answers = append(s.answers, resp)
	return nil
}

// An error of the lessor ends the keep alive stream with that error and
// sends no answer: an answer with a time to live of 0 would tell the client
// that its lease is gone.
func TestLeaseKeepAliveLessorErrorEndsStream(t *testing.T) {
	down := errors.New("storage is down")
	kv := server.New(nil, &fakeLessor{err: down}, "", 0, "")
	stream := &keepAliveStream{ctx: t.Context(), requests: []*etcdserverpb.LeaseKeepAliveRequest{{ID: 1 << 30}}}

	if err := kv.LeaseKeepAlive(stream); !errors.Is(err, down) {
		t.Errorf("keep alive ended with %v, want %v", err, down)
	}
	if len(stream.answers) != 0 {
		t.Errorf("keep alive answered %v, want no answer", stream.answers)
	}
}

// A grant for no time at all gets the shortest time to live, as in etcd,
// and the answer says so.
func TestLeaseGrantRaisesTTLToShortest(t *testing.T) {
	for _, ttl := range []int64{0, -5} {
		lessor := &fakeLessor{id: 1 << 30}
		kv := server.New(nil, lessor, "", 0, "")
		resp, err := kv.LeaseGrant(t.Context(), &etcdserverpb.LeaseGrantRequest{TTL: ttl})
		if err != nil || resp.TTL != 1 || lessor.asked != 1 {
			t.Errorf("grant for %d seconds: answer %v, error %v, the lessor was asked for %d; want 1 second", ttl, resp, err, lessor.asked)
		}
	}
}
