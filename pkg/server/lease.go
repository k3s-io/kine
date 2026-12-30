package server

import (
	"context"
	"errors"
	"io"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var ErrLeaseIDChosenByServer = status.Error(codes.InvalidArgument, "etcdserver: the lease ID is chosen by the server")

// explicit interface check
var _ etcdserverpb.LeaseServer = (*KVServerBridge)(nil)

func (s *KVServerBridge) LeaseGrant(ctx context.Context, req *etcdserverpb.LeaseGrantRequest) (*etcdserverpb.LeaseGrantResponse, error) {
	if req.ID != 0 {
		return nil, ErrLeaseIDChosenByServer
	}
	// etcd raises a time to live to its shortest one as well
	ttl := max(req.TTL, 1)
	id, err := s.lessor.Grant(ctx, ttl)
	if err != nil {
		return nil, err
	}
	return &etcdserverpb.LeaseGrantResponse{
		Header: &etcdserverpb.ResponseHeader{},
		ID:     id,
		TTL:    ttl,
	}, nil
}

func (s *KVServerBridge) LeaseRevoke(ctx context.Context, req *etcdserverpb.LeaseRevokeRequest) (*etcdserverpb.LeaseRevokeResponse, error) {
	if err := s.lessor.Revoke(ctx, req.ID); err != nil {
		return nil, err
	}
	return &etcdserverpb.LeaseRevokeResponse{Header: &etcdserverpb.ResponseHeader{}}, nil
}

// LeaseKeepAlive answers a lease that does not exist with a time to live of
// 0, the way etcd does; an error of the lessor ends the stream.
func (s *KVServerBridge) LeaseKeepAlive(stream etcdserverpb.Lease_LeaseKeepAliveServer) error {
	for {
		req, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		ttl, err := s.lessor.Renew(stream.Context(), req.ID)
		if err != nil {
			return err
		}
		resp := &etcdserverpb.LeaseKeepAliveResponse{
			Header: &etcdserverpb.ResponseHeader{},
			ID:     req.ID,
			TTL:    ttl,
		}
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
}

func (s *KVServerBridge) LeaseTimeToLive(context.Context, *etcdserverpb.LeaseTimeToLiveRequest) (*etcdserverpb.LeaseTimeToLiveResponse, error) {
	return nil, errors.New("lease time to live is not supported")
}

func (s *KVServerBridge) LeaseLeases(context.Context, *etcdserverpb.LeaseLeasesRequest) (*etcdserverpb.LeaseLeasesResponse, error) {
	return nil, errors.New("lease leases is not supported")
}
