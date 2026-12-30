package consensus

import (
	"bytes"
	"net"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"raft-scheduler/internal/storage"
)

func TestProtoWireRoundTrip(t *testing.T) {
	orig := &AppendEntriesArgs{
		Term:         7,
		LeaderID:     2,
		PrevLogIndex: 10,
		PrevLogTerm:  6,
		Entries: []LogEntry{
			{Term: 7, Command: []byte("enqueue:job-1")},
			{Term: 7, Command: []byte("ack:job-1")},
		},
		LeaderCommit: 9,
	}
	data := orig.MarshalProto()
	var decoded AppendEntriesArgs
	if err := decoded.UnmarshalProto(data); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.Term != orig.Term || decoded.LeaderID != orig.LeaderID ||
		decoded.PrevLogIndex != orig.PrevLogIndex || decoded.LeaderCommit != orig.LeaderCommit ||
		len(decoded.Entries) != 2 || !bytes.Equal(decoded.Entries[1].Command, orig.Entries[1].Command) {
		t.Fatalf("round-trip mismatch: %+v", decoded)
	}
}

type testNode struct {
	id        int
	addr      string
	lis       net.Listener
	grpcSrv   *grpc.Server
	transport *GRPCTransport
	store     *storage.BadgerStore
	raft      *Raft
	applyCh   chan ApplyMsg
}

func startTestGRPCCluster(t *testing.T, n int) []*testNode {
	t.Helper()
	nodes := make([]*testNode, n)
	addrs := make([]string, n)

	for i := 0; i < n; i++ {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen %d: %v", i, err)
		}
		addrs[i] = lis.Addr().String()
		store, err := storage.OpenBadger(filepath.Join(t.TempDir(), "node"))
		if err != nil {
			t.Fatalf("badger %d: %v", i, err)
		}
		nodes[i] = &testNode{
			id:      i,
			addr:    addrs[i],
			lis:     lis,
			store:   store,
			applyCh: make(chan ApplyMsg, 128),
		}
	}

	for i := 0; i < n; i++ {
		nodes[i].transport = NewGRPCTransport(addrs)
		rf, err := NewRaft(n, i, nodes[i].store, nodes[i].transport, nodes[i].applyCh)
		if err != nil {
			t.Fatalf("new raft %d: %v", i, err)
		}
		nodes[i].raft = rf
		srv := grpc.NewServer()
		RegisterRaftService(srv, rf)
		nodes[i].grpcSrv = srv
		go func(s *grpc.Server, l net.Listener) {
			_ = s.Serve(l)
		}(srv, nodes[i].lis)
	}

	t.Cleanup(func() {
		for _, nd := range nodes {
			if nd.raft != nil {
				nd.raft.Kill()
			}
			if nd.grpcSrv != nil {
				nd.grpcSrv.Stop()
			}
			if nd.transport != nil {
				_ = nd.transport.Close()
			}
			if nd.store != nil {
				_ = nd.store.Close()
			}
		}
	})
	return nodes
}

func waitForLeader(t *testing.T, nodes []*testNode) int {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for i, nd := range nodes {
			if nd.raft == nil || nd.raft.killed() {
				continue
			}
			if _, ok := nd.raft.GetState(); ok {
				return i
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("timed out waiting for leader")
	return -1
}

func TestGRPCRaftClusterBadgerAndFailover(t *testing.T) {
	nodes := startTestGRPCCluster(t, 3)

	leader := waitForLeader(t, nodes)
	cmd := []byte("task:enqueue:1001")
	idx, _, ok := nodes[leader].raft.Start(cmd)
	if !ok {
		t.Fatalf("leader %d refused Start()", leader)
	}

	// Verify commit on all 3 nodes via gRPC
	for i, nd := range nodes {
		select {
		case msg := <-nd.applyCh:
			if !msg.CommandValid || msg.CommandIndex != idx || !bytes.Equal(msg.Command, cmd) {
				t.Fatalf("node %d unexpected apply msg: %+v", i, msg)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("node %d timed out waiting for commit", i)
		}
	}

	// Verify snapshot compaction persists cleanly to BadgerDB
	nodes[leader].raft.Snapshot(idx, []byte("snap-at-1"))
	snap, err := nodes[leader].store.ReadSnapshot()
	if err != nil || string(snap) != "snap-at-1" {
		t.Fatalf("expected persisted snapshot, got %q err %v", snap, err)
	}

	// Kill leader and verify remaining 2 nodes elect a new leader and replicate
	oldLeader := leader
	nodes[oldLeader].raft.Kill()
	nodes[oldLeader].grpcSrv.Stop()

	newLeader := waitForLeader(t, nodes)
	if newLeader == oldLeader {
		t.Fatalf("expected new leader different from killed %d", oldLeader)
	}

	cmd2 := []byte("task:enqueue:1002")
	idx2, _, ok := nodes[newLeader].raft.Start(cmd2)
	if !ok {
		t.Fatalf("new leader %d refused Start()", newLeader)
	}

	select {
	case msg := <-nodes[newLeader].applyCh:
		if !msg.CommandValid || msg.CommandIndex != idx2 || !bytes.Equal(msg.Command, cmd2) {
			t.Fatalf("new leader unexpected apply msg: %+v", msg)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("new leader timed out waiting for cmd2 commit")
	}
}
