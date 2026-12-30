package consensus

import (
	"context"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

const (
	HeartbeatInterval  = 100 * time.Millisecond
	ElectionTimeoutMin = 300
	ElectionTimeoutMax = 500
	RPCTimeout         = 250 * time.Millisecond
)

// Raft implements a single-group Raft consensus node backed by Storage and Transport.
type Raft struct {
	mu        sync.Mutex
	peerCount int
	me        int
	leaderID  int64
	dead      int32
	stopCh    chan struct{}
	stopOnce  sync.Once

	storage   Storage
	transport Transport
	applyCh   chan ApplyMsg

	role        Role
	currentTerm int64
	votedFor    int64
	log         []LogEntry

	lastIncludedIndex int64
	lastIncludedTerm  int64

	commitIndex int64
	lastApplied int64

	nextIndex  []int64
	matchIndex []int64

	pendingSnapshot *ApplyMsg

	electionTimer  *time.Timer
	heartbeatTimer *time.Timer
	applyCond      *sync.Cond
}

func randomElectionTimeout() time.Duration {
	ms := ElectionTimeoutMin + rand.Intn(ElectionTimeoutMax-ElectionTimeoutMin)
	return time.Duration(ms) * time.Millisecond
}

func (rf *Raft) toSliceIndex(globalIndex int64) int {
	return int(globalIndex - rf.lastIncludedIndex - 1)
}

func (rf *Raft) lastLogIndex() int64 {
	return rf.lastIncludedIndex + int64(len(rf.log))
}

func (rf *Raft) lastLogTerm() int64 {
	if len(rf.log) == 0 {
		return rf.lastIncludedTerm
	}
	return rf.log[len(rf.log)-1].Term
}

func (rf *Raft) termAt(globalIndex int64) int64 {
	if globalIndex == rf.lastIncludedIndex {
		return rf.lastIncludedTerm
	}
	if globalIndex < rf.lastIncludedIndex {
		return -1
	}
	sliceIdx := rf.toSliceIndex(globalIndex)
	if sliceIdx < 0 || sliceIdx >= len(rf.log) {
		return -1
	}
	return rf.log[sliceIdx].Term
}

// GetState returns the current term and whether this node believes it is the leader.
func (rf *Raft) GetState() (int64, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.role == RoleLeader
}

// LeaderID returns the last known leader ID, or -1 if unknown.
func (rf *Raft) LeaderID() int64 {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.leaderID
}

// Stats returns a snapshot of node telemetry.
func (rf *Raft) Stats() NodeStats {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return NodeStats{
		ID:                int64(rf.me),
		Role:              rf.role.String(),
		Term:              rf.currentTerm,
		LeaderID:          rf.leaderID,
		CommitIndex:       rf.commitIndex,
		LastApplied:       rf.lastApplied,
		LastLogIndex:      rf.lastLogIndex(),
		LastIncludedIndex: rf.lastIncludedIndex,
		PeerCount:         rf.peerCount,
	}
}

func (rf *Raft) encodeState() []byte {
	ps := &PersistedState{
		CurrentTerm:       rf.currentTerm,
		VotedFor:          rf.votedFor,
		LastIncludedIndex: rf.lastIncludedIndex,
		LastIncludedTerm:  rf.lastIncludedTerm,
		Log:               rf.log,
	}
	return ps.MarshalProto()
}

func (rf *Raft) persist() {
	_ = rf.storage.SaveRaftState(rf.encodeState())
}

func (rf *Raft) readPersist(data []byte) {
	if len(data) == 0 {
		return
	}
	var ps PersistedState
	if err := ps.UnmarshalProto(data); err != nil {
		return
	}
	rf.currentTerm = ps.CurrentTerm
	rf.votedFor = ps.VotedFor
	rf.log = ps.Log
	rf.lastIncludedIndex = ps.LastIncludedIndex
	rf.lastIncludedTerm = ps.LastIncludedTerm
	rf.commitIndex = ps.LastIncludedIndex
	rf.lastApplied = ps.LastIncludedIndex
}

// CondInstallSnapshot installs a snapshot delivered via ApplyMsg if it is still newer than commitIndex.
func (rf *Raft) CondInstallSnapshot(lastIncludedTerm int64, lastIncludedIndex int64, snapshot []byte) bool {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if lastIncludedIndex <= rf.commitIndex {
		return false
	}

	if lastIncludedIndex <= rf.lastLogIndex() {
		sliceIdx := rf.toSliceIndex(lastIncludedIndex)
		if sliceIdx >= 0 && sliceIdx < len(rf.log) {
			remaining := make([]LogEntry, len(rf.log[sliceIdx+1:]))
			copy(remaining, rf.log[sliceIdx+1:])
			rf.log = remaining
		} else {
			rf.log = nil
		}
	} else {
		rf.log = nil
	}

	rf.lastIncludedIndex = lastIncludedIndex
	rf.lastIncludedTerm = lastIncludedTerm
	rf.commitIndex = lastIncludedIndex
	rf.lastApplied = lastIncludedIndex

	_ = rf.storage.SaveStateAndSnapshot(rf.encodeState(), snapshot)
	return true
}

// Snapshot compacts log entries up through index and atomically persists state + snapshot.
func (rf *Raft) Snapshot(index int64, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if index <= rf.lastIncludedIndex || index > rf.lastLogIndex() {
		return
	}

	sliceIdx := rf.toSliceIndex(index)
	if sliceIdx < 0 || sliceIdx >= len(rf.log) {
		return
	}
	rf.lastIncludedTerm = rf.log[sliceIdx].Term
	remaining := make([]LogEntry, len(rf.log[sliceIdx+1:]))
	copy(remaining, rf.log[sliceIdx+1:])
	rf.log = remaining
	rf.lastIncludedIndex = index

	_ = rf.storage.SaveStateAndSnapshot(rf.encodeState(), snapshot)
}

func (rf *Raft) isMoreUpToDate(lastLogIndex, lastLogTerm int64) bool {
	myLastTerm := rf.lastLogTerm()
	myLastIndex := rf.lastLogIndex()
	if lastLogTerm != myLastTerm {
		return lastLogTerm > myLastTerm
	}
	return lastLogIndex >= myLastIndex
}

// RequestVote handles incoming RequestVote RPCs.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	reply.VoteGranted = false

	if args.Term < rf.currentTerm {
		return
	}

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.role = RoleFollower
		rf.votedFor = -1
		rf.leaderID = -1
		rf.persist()
	}

	reply.Term = rf.currentTerm

	canVote := rf.votedFor == -1 || rf.votedFor == args.CandidateID
	if canVote && rf.isMoreUpToDate(args.LastLogIndex, args.LastLogTerm) {
		rf.votedFor = args.CandidateID
		rf.persist()
		reply.VoteGranted = true
		rf.resetElectionTimer()
	}
}

func (rf *Raft) startElection() {
	rf.role = RoleCandidate
	rf.currentTerm++
	rf.votedFor = int64(rf.me)
	rf.leaderID = -1
	rf.persist()
	rf.resetElectionTimer()

	args := &RequestVoteArgs{
		Term:         rf.currentTerm,
		CandidateID:  int64(rf.me),
		LastLogIndex: rf.lastLogIndex(),
		LastLogTerm:  rf.lastLogTerm(),
	}

	majority := rf.peerCount/2 + 1
	if majority == 1 {
		rf.becomeLeader()
		return
	}

	votes := 1
	for peer := 0; peer < rf.peerCount; peer++ {
		if peer == rf.me {
			continue
		}
		go func(server int) {
			ctx, cancel := context.WithTimeout(context.Background(), RPCTimeout)
			defer cancel()
			reply, err := rf.transport.RequestVote(ctx, server, args)
			if err != nil {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()

			if reply.Term > rf.currentTerm {
				rf.currentTerm = reply.Term
				rf.role = RoleFollower
				rf.votedFor = -1
				rf.leaderID = -1
				rf.persist()
				return
			}
			if rf.role != RoleCandidate || rf.currentTerm != args.Term {
				return
			}
			if reply.VoteGranted {
				votes++
				if votes >= majority {
					rf.becomeLeader()
				}
			}
		}(peer)
	}
}

func (rf *Raft) becomeLeader() {
	rf.role = RoleLeader
	rf.leaderID = int64(rf.me)
	lastIdx := rf.lastLogIndex()
	for i := 0; i < rf.peerCount; i++ {
		rf.nextIndex[i] = lastIdx + 1
		rf.matchIndex[i] = 0
	}
	rf.matchIndex[rf.me] = lastIdx
	rf.heartbeatTimer.Reset(0)
}

func (rf *Raft) resetElectionTimer() {
	rf.electionTimer.Reset(randomElectionTimeout())
}

// AppendEntries handles incoming AppendEntries RPCs (including heartbeats).
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	reply.Success = false

	if args.Term < rf.currentTerm {
		return
	}

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
		rf.persist()
	}
	rf.role = RoleFollower
	rf.leaderID = args.LeaderID
	rf.resetElectionTimer()
	reply.Term = rf.currentTerm

	if args.PrevLogIndex < rf.lastIncludedIndex {
		reply.ConflictIndex = rf.lastIncludedIndex + 1
		reply.ConflictTerm = -1
		return
	}

	if args.PrevLogIndex > rf.lastLogIndex() {
		reply.ConflictIndex = rf.lastLogIndex() + 1
		reply.ConflictTerm = -1
		return
	}

	if rf.termAt(args.PrevLogIndex) != args.PrevLogTerm {
		conflictTerm := rf.termAt(args.PrevLogIndex)
		reply.ConflictTerm = conflictTerm
		idx := args.PrevLogIndex
		for idx > rf.lastIncludedIndex && rf.termAt(idx-1) == conflictTerm {
			idx--
		}
		reply.ConflictIndex = idx
		return
	}

	changed := false
	for i, entry := range args.Entries {
		globalIdx := args.PrevLogIndex + 1 + int64(i)
		if globalIdx <= rf.lastIncludedIndex {
			continue
		}
		sliceIdx := rf.toSliceIndex(globalIdx)
		if sliceIdx < len(rf.log) {
			if rf.log[sliceIdx].Term != entry.Term {
				rf.log = rf.log[:sliceIdx]
				for _, e := range args.Entries[i:] {
					rf.log = append(rf.log, LogEntry{Term: e.Term, Command: copyBytes(e.Command)})
				}
				changed = true
				break
			}
		} else {
			for _, e := range args.Entries[i:] {
				rf.log = append(rf.log, LogEntry{Term: e.Term, Command: copyBytes(e.Command)})
			}
			changed = true
			break
		}
	}
	if changed {
		rf.persist()
	}
	reply.Success = true

	if args.LeaderCommit > rf.commitIndex {
		newCommit := args.LeaderCommit
		if rf.lastLogIndex() < newCommit {
			newCommit = rf.lastLogIndex()
		}
		if newCommit > rf.commitIndex {
			rf.commitIndex = newCommit
			rf.applyCond.Signal()
		}
	}
}

// InstallSnapshot handles incoming InstallSnapshot RPCs.
func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm

	if args.Term < rf.currentTerm {
		return
	}

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
		rf.persist()
	}
	rf.role = RoleFollower
	rf.leaderID = args.LeaderID
	rf.resetElectionTimer()
	reply.Term = rf.currentTerm

	if args.LastIncludedIndex <= rf.lastIncludedIndex {
		return
	}

	rf.pendingSnapshot = &ApplyMsg{
		SnapshotValid: true,
		Snapshot:      copyBytes(args.Data),
		SnapshotTerm:  args.LastIncludedTerm,
		SnapshotIndex: args.LastIncludedIndex,
	}
	rf.applyCond.Signal()
}

func (rf *Raft) replicateTo(peer int) {
	rf.mu.Lock()
	if rf.role != RoleLeader {
		rf.mu.Unlock()
		return
	}

	nextIdx := rf.nextIndex[peer]
	if nextIdx <= rf.lastIncludedIndex {
		snap, err := rf.storage.ReadSnapshot()
		if err != nil {
			rf.mu.Unlock()
			return
		}
		args := &InstallSnapshotArgs{
			Term:              rf.currentTerm,
			LeaderID:          int64(rf.me),
			LastIncludedIndex: rf.lastIncludedIndex,
			LastIncludedTerm:  rf.lastIncludedTerm,
			Data:              snap,
		}
		rf.mu.Unlock()

		ctx, cancel := context.WithTimeout(context.Background(), RPCTimeout*2)
		defer cancel()
		reply, err := rf.transport.InstallSnapshot(ctx, peer, args)
		if err != nil {
			return
		}

		rf.mu.Lock()
		defer rf.mu.Unlock()
		if reply.Term > rf.currentTerm {
			rf.currentTerm = reply.Term
			rf.role = RoleFollower
			rf.votedFor = -1
			rf.leaderID = -1
			rf.persist()
			return
		}
		if rf.role != RoleLeader || rf.currentTerm != args.Term {
			return
		}
		if args.LastIncludedIndex+1 > rf.nextIndex[peer] {
			rf.nextIndex[peer] = args.LastIncludedIndex + 1
		}
		if args.LastIncludedIndex > rf.matchIndex[peer] {
			rf.matchIndex[peer] = args.LastIncludedIndex
		}
		return
	}

	prevLogIndex := nextIdx - 1
	prevLogTerm := rf.termAt(prevLogIndex)

	var entries []LogEntry
	if nextIdx <= rf.lastLogIndex() {
		sliceStart := rf.toSliceIndex(nextIdx)
		entries = make([]LogEntry, len(rf.log[sliceStart:]))
		for i, e := range rf.log[sliceStart:] {
			entries[i] = LogEntry{Term: e.Term, Command: copyBytes(e.Command)}
		}
	}

	args := &AppendEntriesArgs{
		Term:         rf.currentTerm,
		LeaderID:     int64(rf.me),
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      entries,
		LeaderCommit: rf.commitIndex,
	}
	rf.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), RPCTimeout)
	defer cancel()
	reply, err := rf.transport.AppendEntries(ctx, peer, args)
	if err != nil {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()

	if reply.Term > rf.currentTerm {
		rf.currentTerm = reply.Term
		rf.role = RoleFollower
		rf.votedFor = -1
		rf.leaderID = -1
		rf.persist()
		return
	}
	if rf.role != RoleLeader || rf.currentTerm != args.Term {
		return
	}

	if reply.Success {
		newMatch := args.PrevLogIndex + int64(len(args.Entries))
		if newMatch > rf.matchIndex[peer] {
			rf.matchIndex[peer] = newMatch
		}
		rf.nextIndex[peer] = rf.matchIndex[peer] + 1
		rf.tryCommit()
	} else {
		if reply.ConflictTerm == -1 {
			rf.nextIndex[peer] = reply.ConflictIndex
		} else {
			newNext := reply.ConflictIndex
			for i := rf.lastLogIndex(); i > rf.lastIncludedIndex; i-- {
				if rf.termAt(i) == reply.ConflictTerm {
					newNext = i + 1
					break
				}
			}
			rf.nextIndex[peer] = newNext
		}
		if rf.nextIndex[peer] < 1 {
			rf.nextIndex[peer] = 1
		}
	}
}

func (rf *Raft) tryCommit() {
	for n := rf.lastLogIndex(); n > rf.commitIndex; n-- {
		if rf.termAt(n) != rf.currentTerm {
			continue
		}
		count := 1
		for peer := 0; peer < rf.peerCount; peer++ {
			if peer != rf.me && rf.matchIndex[peer] >= n {
				count++
			}
		}
		if count > rf.peerCount/2 {
			rf.commitIndex = n
			rf.applyCond.Signal()
			break
		}
	}
}

// Start proposes a new command to the Raft cluster.
func (rf *Raft) Start(command []byte) (int64, int64, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.role != RoleLeader || rf.killed() {
		return -1, -1, false
	}

	entry := LogEntry{
		Term:    rf.currentTerm,
		Command: copyBytes(command),
	}
	rf.log = append(rf.log, entry)
	rf.persist()

	index := rf.lastLogIndex()
	term := rf.currentTerm
	rf.matchIndex[rf.me] = index

	if rf.peerCount == 1 {
		rf.tryCommit()
	} else {
		rf.heartbeatTimer.Reset(0)
	}
	return index, term, true
}

func (rf *Raft) applier() {
	for !rf.killed() {
		rf.mu.Lock()
		for !rf.killed() && rf.pendingSnapshot == nil && rf.lastApplied >= rf.commitIndex {
			rf.applyCond.Wait()
		}
		if rf.killed() {
			rf.mu.Unlock()
			return
		}

		if rf.pendingSnapshot != nil {
			msg := *rf.pendingSnapshot
			rf.pendingSnapshot = nil
			rf.mu.Unlock()
			select {
			case rf.applyCh <- msg:
			case <-rf.stopCh:
				return
			}
			continue
		}

		commitIndex := rf.commitIndex
		startIdx := rf.lastApplied + 1
		lastIncludedIndex := rf.lastIncludedIndex
		entries := make([]LogEntry, 0, commitIndex-startIdx+1)
		for i := startIdx; i <= commitIndex; i++ {
			if i <= lastIncludedIndex {
				continue
			}
			si := rf.toSliceIndex(i)
			if si < 0 || si >= len(rf.log) {
				break
			}
			entries = append(entries, LogEntry{
				Term:    rf.log[si].Term,
				Command: copyBytes(rf.log[si].Command),
			})
		}
		rf.mu.Unlock()

		var appliedUpTo int64
		for i, entry := range entries {
			globalIdx := startIdx + int64(i)
			if globalIdx <= lastIncludedIndex {
				continue
			}
			select {
			case rf.applyCh <- ApplyMsg{
				CommandValid: true,
				Command:      entry.Command,
				CommandIndex: globalIdx,
				CommandTerm:  entry.Term,
			}:
				appliedUpTo = globalIdx
			case <-rf.stopCh:
				return
			}
		}

		if appliedUpTo > 0 {
			rf.mu.Lock()
			if appliedUpTo > rf.lastApplied {
				rf.lastApplied = appliedUpTo
			}
			rf.mu.Unlock()
		}
	}
}

// Kill gracefully stops the Raft node background goroutines.
func (rf *Raft) Kill() {
	rf.stopOnce.Do(func() {
		atomic.StoreInt32(&rf.dead, 1)
		close(rf.stopCh)
		rf.mu.Lock()
		rf.applyCond.Broadcast()
		rf.mu.Unlock()
	})
}

func (rf *Raft) killed() bool {
	return atomic.LoadInt32(&rf.dead) == 1
}

func (rf *Raft) ticker() {
	for {
		select {
		case <-rf.stopCh:
			return
		case <-rf.electionTimer.C:
			rf.mu.Lock()
			if !rf.killed() && rf.role != RoleLeader {
				rf.startElection()
			}
			rf.mu.Unlock()
		case <-rf.heartbeatTimer.C:
			rf.mu.Lock()
			if !rf.killed() && rf.role == RoleLeader {
				for peer := 0; peer < rf.peerCount; peer++ {
					if peer == rf.me {
						continue
					}
					go rf.replicateTo(peer)
				}
				rf.heartbeatTimer.Reset(HeartbeatInterval)
			}
			rf.mu.Unlock()
		}
	}
}

// NewRaft constructs and starts a Raft node using durable Storage and network Transport.
func NewRaft(peerCount, me int, storage Storage, transport Transport, applyCh chan ApplyMsg) (*Raft, error) {
	rf := &Raft{
		peerCount:      peerCount,
		me:             me,
		leaderID:       -1,
		stopCh:         make(chan struct{}),
		storage:        storage,
		transport:      transport,
		applyCh:        applyCh,
		role:           RoleFollower,
		votedFor:       -1,
		nextIndex:      make([]int64, peerCount),
		matchIndex:     make([]int64, peerCount),
		electionTimer:  time.NewTimer(randomElectionTimeout()),
		heartbeatTimer: time.NewTimer(HeartbeatInterval),
	}
	rf.applyCond = sync.NewCond(&rf.mu)

	state, err := storage.ReadRaftState()
	if err != nil {
		return nil, err
	}
	rf.readPersist(state)

	go rf.ticker()
	go rf.applier()
	return rf, nil
}
