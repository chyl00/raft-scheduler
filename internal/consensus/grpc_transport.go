package consensus

import (
	"context"
	"fmt"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	raftServiceName      = "raftscheduler.raft.v1.RaftService"
	methodRequestVote    = "/" + raftServiceName + "/RequestVote"
	methodAppendEntries  = "/" + raftServiceName + "/AppendEntries"
	methodInstallSnapshot = "/" + raftServiceName + "/InstallSnapshot"
)

// RegisterRaftService registers the RaftService gRPC handlers matching api/proto/raft.proto.
func RegisterRaftService(s grpc.ServiceRegistrar, h RPCHandler) {
	desc := grpc.ServiceDesc{
		ServiceName: raftServiceName,
		HandlerType: (*RPCHandler)(nil),
		Methods: []grpc.MethodDesc{
			{
				MethodName: "RequestVote",
				Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
					in := new(RequestVoteArgs)
					if err := dec(in); err != nil {
						return nil, err
					}
					handler := func(ctx context.Context, req any) (any, error) {
						reply := new(RequestVoteReply)
						srv.(RPCHandler).RequestVote(req.(*RequestVoteArgs), reply)
						return reply, nil
					}
					if interceptor == nil {
						return handler(ctx, in)
					}
					info := &grpc.UnaryServerInfo{Server: srv, FullMethod: methodRequestVote}
					return interceptor(ctx, in, info, handler)
				},
			},
			{
				MethodName: "AppendEntries",
				Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
					in := new(AppendEntriesArgs)
					if err := dec(in); err != nil {
						return nil, err
					}
					handler := func(ctx context.Context, req any) (any, error) {
						reply := new(AppendEntriesReply)
						srv.(RPCHandler).AppendEntries(req.(*AppendEntriesArgs), reply)
						return reply, nil
					}
					if interceptor == nil {
						return handler(ctx, in)
					}
					info := &grpc.UnaryServerInfo{Server: srv, FullMethod: methodAppendEntries}
					return interceptor(ctx, in, info, handler)
				},
			},
			{
				MethodName: "InstallSnapshot",
				Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
					in := new(InstallSnapshotArgs)
					if err := dec(in); err != nil {
						return nil, err
					}
					handler := func(ctx context.Context, req any) (any, error) {
						reply := new(InstallSnapshotReply)
						srv.(RPCHandler).InstallSnapshot(req.(*InstallSnapshotArgs), reply)
						return reply, nil
					}
					if interceptor == nil {
						return handler(ctx, in)
					}
					info := &grpc.UnaryServerInfo{Server: srv, FullMethod: methodInstallSnapshot}
					return interceptor(ctx, in, info, handler)
				},
			},
		},
		Streams:  []grpc.StreamDesc{},
		Metadata: "api/proto/raft.proto",
	}
	s.RegisterService(&desc, h)
}

// GRPCTransport implements Transport over gRPC + Protobuf wire format.
type GRPCTransport struct {
	mu    sync.RWMutex
	addrs []string
	conns []*grpc.ClientConn
}

// NewGRPCTransport creates a lazy-dialing gRPC client pool for all cluster peer addresses.
func NewGRPCTransport(addrs []string) *GRPCTransport {
	cp := make([]string, len(addrs))
	copy(cp, addrs)
	return &GRPCTransport{
		addrs: cp,
		conns: make([]*grpc.ClientConn, len(cp)),
	}
}

func (t *GRPCTransport) getConn(peerID int) (*grpc.ClientConn, error) {
	if peerID < 0 || peerID >= len(t.addrs) {
		return nil, fmt.Errorf("consensus: invalid peer id %d", peerID)
	}
	t.mu.RLock()
	conn := t.conns[peerID]
	t.mu.RUnlock()
	if conn != nil {
		return conn, nil
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	if t.conns[peerID] != nil {
		return t.conns[peerID], nil
	}
	c, err := grpc.NewClient(
		t.addrs[peerID],
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.ForceCodec(protoWireCodec{})),
	)
	if err != nil {
		return nil, err
	}
	t.conns[peerID] = c
	return c, nil
}

func (t *GRPCTransport) RequestVote(ctx context.Context, peerID int, args *RequestVoteArgs) (*RequestVoteReply, error) {
	conn, err := t.getConn(peerID)
	if err != nil {
		return nil, err
	}
	reply := new(RequestVoteReply)
	if err := conn.Invoke(ctx, methodRequestVote, args, reply); err != nil {
		return nil, err
	}
	return reply, nil
}

func (t *GRPCTransport) AppendEntries(ctx context.Context, peerID int, args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	conn, err := t.getConn(peerID)
	if err != nil {
		return nil, err
	}
	reply := new(AppendEntriesReply)
	if err := conn.Invoke(ctx, methodAppendEntries, args, reply); err != nil {
		return nil, err
	}
	return reply, nil
}

func (t *GRPCTransport) InstallSnapshot(ctx context.Context, peerID int, args *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	conn, err := t.getConn(peerID)
	if err != nil {
		return nil, err
	}
	reply := new(InstallSnapshotReply)
	if err := conn.Invoke(ctx, methodInstallSnapshot, args, reply); err != nil {
		return nil, err
	}
	return reply, nil
}

func (t *GRPCTransport) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	var firstErr error
	for i, c := range t.conns {
		if c != nil {
			if err := c.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
			t.conns[i] = nil
		}
	}
	return firstErr
}
