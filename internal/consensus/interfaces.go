package consensus

import "context"

// Storage abstracts durable persistence for Raft state and snapshots.
type Storage interface {
	SaveRaftState(state []byte) error
	ReadRaftState() ([]byte, error)
	SaveStateAndSnapshot(state []byte, snapshot []byte) error
	ReadSnapshot() ([]byte, error)
}

// Transport abstracts inter-node Raft RPC communication.
type Transport interface {
	RequestVote(ctx context.Context, peerID int, args *RequestVoteArgs) (*RequestVoteReply, error)
	AppendEntries(ctx context.Context, peerID int, args *AppendEntriesArgs) (*AppendEntriesReply, error)
	InstallSnapshot(ctx context.Context, peerID int, args *InstallSnapshotArgs) (*InstallSnapshotReply, error)
	Close() error
}

// RPCHandler handles incoming Raft RPC requests on the server side.
type RPCHandler interface {
	RequestVote(args *RequestVoteArgs, reply *RequestVoteReply)
	AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply)
	InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply)
}
