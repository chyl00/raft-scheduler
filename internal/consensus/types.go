package consensus

// Role represents the Raft role of a node.
type Role int

const (
	RoleFollower Role = iota
	RoleCandidate
	RoleLeader
)

func (r Role) String() string {
	switch r {
	case RoleFollower:
		return "follower"
	case RoleCandidate:
		return "candidate"
	case RoleLeader:
		return "leader"
	default:
		return "unknown"
	}
}

// ApplyMsg is delivered from the Raft consensus core to the state machine.
type ApplyMsg struct {
	CommandValid bool
	Command      []byte
	CommandIndex int64
	CommandTerm  int64

	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  int64
	SnapshotIndex int64
}

// LogEntry represents a single replicated Raft log entry.
type LogEntry struct {
	Term    int64
	Command []byte
}

// PersistedState captures durable Raft consensus metadata and log suffix.
type PersistedState struct {
	CurrentTerm       int64
	VotedFor          int64
	LastIncludedIndex int64
	LastIncludedTerm  int64
	Log               []LogEntry
}

// RequestVoteArgs matches raft.proto RequestVoteRequest.
type RequestVoteArgs struct {
	Term         int64
	CandidateID  int64
	LastLogIndex int64
	LastLogTerm  int64
}

// RequestVoteReply matches raft.proto RequestVoteResponse.
type RequestVoteReply struct {
	Term        int64
	VoteGranted bool
}

// AppendEntriesArgs matches raft.proto AppendEntriesRequest.
type AppendEntriesArgs struct {
	Term         int64
	LeaderID     int64
	PrevLogIndex int64
	PrevLogTerm  int64
	Entries      []LogEntry
	LeaderCommit int64
}

// AppendEntriesReply matches raft.proto AppendEntriesResponse.
type AppendEntriesReply struct {
	Term          int64
	Success       bool
	ConflictTerm  int64
	ConflictIndex int64
}

// InstallSnapshotArgs matches raft.proto InstallSnapshotRequest.
type InstallSnapshotArgs struct {
	Term              int64
	LeaderID          int64
	LastIncludedIndex int64
	LastIncludedTerm  int64
	Data              []byte
}

// InstallSnapshotReply matches raft.proto InstallSnapshotResponse.
type InstallSnapshotReply struct {
	Term int64
}

// NodeStats exposes Raft runtime telemetry for health checks and Prometheus.
type NodeStats struct {
	ID                int64  `json:"id"`
	Role              string `json:"role"`
	Term              int64  `json:"term"`
	LeaderID          int64  `json:"leader_id"`
	CommitIndex       int64  `json:"commit_index"`
	LastApplied       int64  `json:"last_applied"`
	LastLogIndex      int64  `json:"last_log_index"`
	LastIncludedIndex int64  `json:"last_included_index"`
	PeerCount         int    `json:"peer_count"`
}
