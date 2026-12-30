package raft

import (
	"fmt"
	"testing"
	"time"

	"raft-scheduler/src/labrpc"
)

func makeTestCluster(t *testing.T, n int) (*labrpc.Network, []*Raft, []*Persister, []chan ApplyMsg) {
	t.Helper()
	net := labrpc.MakeNetwork()
	servers := make([]*Raft, n)
	persisters := make([]*Persister, n)
	applyChs := make([]chan ApplyMsg, n)
	ends := make([][]*labrpc.ClientEnd, n)
	for i := 0; i < n; i++ {
		ends[i] = make([]*labrpc.ClientEnd, n)
		for j := 0; j < n; j++ {
			name := fmt.Sprintf("end-%d-%d", i, j)
			ends[i][j] = net.MakeEnd(name)
			net.Connect(name, j)
			net.Enable(name, true)
		}
		persisters[i] = MakePersister()
		applyChs[i] = make(chan ApplyMsg, 64)
	}
	for i := 0; i < n; i++ {
		rf := Make(ends[i], i, persisters[i], applyChs[i])
		servers[i] = rf
		svc := labrpc.MakeService(rf)
		srv := labrpc.MakeServer()
		srv.AddService(svc)
		net.AddServer(i, srv)
	}
	t.Cleanup(func() {
		for _, rf := range servers {
			if rf != nil {
				rf.Kill()
			}
		}
		net.Cleanup()
	})
	return net, servers, persisters, applyChs
}

func TestRaftElectionAndReplicate(t *testing.T) {
	_, servers, _, applyChs := makeTestCluster(t, 3)

	// Wait for leader election
	leader := -1
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for i, rf := range servers {
			if _, isLeader := rf.GetState(); isLeader {
				leader = i
				break
			}
		}
		if leader >= 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if leader < 0 {
		t.Fatal("expected a leader to be elected within 5s")
	}

	idx, _, ok := servers[leader].Start("hello-raft")
	if !ok {
		t.Fatalf("leader %d refused Start()", leader)
	}

	// Confirm commit on leader applyCh
	select {
	case msg := <-applyChs[leader]:
		if !msg.CommandValid || msg.CommandIndex != idx || msg.Command != "hello-raft" {
			t.Fatalf("unexpected apply msg: %+v", msg)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for command to be applied")
	}
}
