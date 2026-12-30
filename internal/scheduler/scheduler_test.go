package scheduler

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"raft-scheduler/internal/consensus"
	"raft-scheduler/internal/storage"
)

type testSchedNode struct {
	id        int
	lis       net.Listener
	grpcSrv   *grpc.Server
	transport *consensus.GRPCTransport
	store     *storage.BadgerStore
	rf        *consensus.Raft
	sched     *Scheduler
}

func startSchedCluster(t *testing.T, n int, cfg Config) []*testSchedNode {
	t.Helper()
	nodes := make([]*testSchedNode, n)
	addrs := make([]string, n)

	for i := 0; i < n; i++ {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen %d: %v", i, err)
		}
		addrs[i] = lis.Addr().String()
		store, err := storage.OpenBadger(filepath.Join(t.TempDir(), "db"))
		if err != nil {
			t.Fatalf("badger %d: %v", i, err)
		}
		nodes[i] = &testSchedNode{id: i, lis: lis, store: store}
	}

	for i := 0; i < n; i++ {
		applyCh := make(chan consensus.ApplyMsg, 256)
		nodes[i].transport = consensus.NewGRPCTransport(addrs)
		rf, err := consensus.NewRaft(n, i, nodes[i].store, nodes[i].transport, applyCh)
		if err != nil {
			t.Fatalf("raft %d: %v", i, err)
		}
		nodes[i].rf = rf
		sched := New(cfg, rf, nodes[i].store, applyCh)
		sched.Start()
		nodes[i].sched = sched

		srv := grpc.NewServer()
		consensus.RegisterRaftService(srv, rf)
		nodes[i].grpcSrv = srv
		go func(s *grpc.Server, l net.Listener) {
			_ = s.Serve(l)
		}(srv, nodes[i].lis)
	}

	t.Cleanup(func() {
		for _, nd := range nodes {
			if nd.sched != nil {
				nd.sched.Stop()
			}
			if nd.rf != nil {
				nd.rf.Kill()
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

func waitLeader(t *testing.T, nodes []*testSchedNode) *testSchedNode {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, nd := range nodes {
			if nd.sched.IsLeader() {
				return nd
			}
		}
		time.Sleep(40 * time.Millisecond)
	}
	t.Fatal("timed out waiting for leader")
	return nil
}

func TestSchedulerLifecycleAndIdempotency(t *testing.T) {
	cfg := DefaultConfig()
	cfg.ReaperInterval = 10 * time.Second // manual trigger control
	nodes := startSchedCluster(t, 3, cfg)
	leader := waitLeader(t, nodes)
	ctx := context.Background()

	// Idempotent enqueue
	t1, err := leader.sched.Enqueue(ctx, EnqueueRequest{
		Queue:          "emails",
		Type:           "send",
		Payload:        `{"to":"a@example.com"}`,
		Priority:       10,
		IdempotencyKey: "email-a",
	})
	if err != nil {
		t.Fatalf("enqueue t1: %v", err)
	}
	t1Dup, err := leader.sched.Enqueue(ctx, EnqueueRequest{
		Queue:          "emails",
		Type:           "send",
		Payload:        `{"to":"a@example.com"}`,
		Priority:       10,
		IdempotencyKey: "email-a",
	})
	if err != nil || t1Dup.ID != t1.ID {
		t.Fatalf("expected idempotent task %s, got %+v err=%v", t1.ID, t1Dup, err)
	}

	// Higher priority task should be claimed first
	tHigh, err := leader.sched.Enqueue(ctx, EnqueueRequest{
		Queue:    "emails",
		Type:     "send",
		Payload:  `{"to":"vip@example.com"}`,
		Priority: 90,
	})
	if err != nil {
		t.Fatalf("enqueue high: %v", err)
	}

	// Register worker
	if err := leader.sched.RegisterWorker(ctx, WorkerInfo{
		ID:          "worker-1",
		Hostname:    "node-a",
		Queues:      []string{"emails"},
		Concurrency: 4,
	}); err != nil {
		t.Fatalf("register worker: %v", err)
	}

	claimed, err := leader.sched.Claim(ctx, ClaimRequest{
		Queue:        "emails",
		WorkerID:     "worker-1",
		LeaseSeconds: 10,
	})
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if claimed.ID != tHigh.ID || claimed.AttemptToken != 1 {
		t.Fatalf("expected high priority task %s with token 1, got %+v", tHigh.ID, claimed)
	}

	// Heartbeat renew
	beat, err := leader.sched.Heartbeat(ctx, HeartbeatRequest{
		TaskID:       claimed.ID,
		WorkerID:     "worker-1",
		AttemptToken: claimed.AttemptToken,
		LeaseSeconds: 20,
	})
	if err != nil || beat.LeaseUntilUnix <= claimed.LeaseUntilUnix-1 {
		t.Fatalf("heartbeat failed: %+v err=%v", beat, err)
	}

	// Ack
	acked, err := leader.sched.Ack(ctx, AckRequest{
		TaskID:       claimed.ID,
		WorkerID:     "worker-1",
		AttemptToken: claimed.AttemptToken,
		Result:       "sent",
	})
	if err != nil || acked.Status != StatusSucceeded {
		t.Fatalf("ack failed: %+v err=%v", acked, err)
	}

	// Cancel remaining pending task
	canceled, err := leader.sched.Cancel(ctx, t1.ID)
	if err != nil || canceled.Status != StatusCanceled {
		t.Fatalf("cancel failed: %+v err=%v", canceled, err)
	}

	// Queue should now be empty
	if _, err := leader.sched.Claim(ctx, ClaimRequest{Queue: "emails", WorkerID: "worker-1"}); !errors.Is(err, ErrQueueEmpty) {
		t.Fatalf("expected ErrQueueEmpty, got %v", err)
	}

	// Verify stats
	stats, err := leader.sched.Stats()
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	st := stats["emails"]
	if st.Succeeded != 1 || st.Canceled != 1 || st.Pending != 0 || st.Running != 0 {
		t.Fatalf("unexpected stats: %+v", st)
	}
}

func TestSchedulerFencingTokenAndRetryDLQ(t *testing.T) {
	cfg := DefaultConfig()
	cfg.RetryBackoffBaseSeconds = 0 // immediate retry eligible
	cfg.ReaperInterval = 10 * time.Second
	nodes := startSchedCluster(t, 1, cfg)
	leader := waitLeader(t, nodes)
	ctx := context.Background()

	task, err := leader.sched.Enqueue(ctx, EnqueueRequest{
		Queue:        "jobs",
		Type:         "train",
		MaxRetries:   2,
		LeaseSeconds: 1,
	})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	// Worker 1 claims
	c1, err := leader.sched.Claim(ctx, ClaimRequest{Queue: "jobs", WorkerID: "w1", LeaseSeconds: 1})
	if err != nil {
		t.Fatalf("claim 1: %v", err)
	}

	// Wait for lease to expire and reap
	time.Sleep(1100 * time.Millisecond)
	reaped, _, _, err := leader.sched.TriggerMaintenance(ctx)
	if err != nil || reaped != 1 {
		t.Fatalf("expected 1 reaped task, got %d err=%v", reaped, err)
	}

	// Stale worker 1 tries to ACK -> MUST fail with ErrFencingMismatch
	if _, err := leader.sched.Ack(ctx, AckRequest{
		TaskID:       task.ID,
		WorkerID:     "w1",
		AttemptToken: c1.AttemptToken,
	}); !errors.Is(err, ErrFencingMismatch) {
		t.Fatalf("expected ErrFencingMismatch for stale worker, got %v", err)
	}

	// Worker 2 claims attempt 2 (token must be > c1.AttemptToken)
	c2, err := leader.sched.Claim(ctx, ClaimRequest{Queue: "jobs", WorkerID: "w2", LeaseSeconds: 10})
	if err != nil {
		t.Fatalf("claim 2: %v", err)
	}
	if c2.AttemptToken <= c1.AttemptToken || c2.Attempts != 2 {
		t.Fatalf("expected bumped attempt/token, got c1=%+v c2=%+v", c1, c2)
	}

	// Worker 2 fails on attempt 2 (== MaxRetries) -> must move to DLQ (dead)
	failed, err := leader.sched.Fail(ctx, FailRequest{
		TaskID:       c2.ID,
		WorkerID:     "w2",
		AttemptToken: c2.AttemptToken,
		Error:        "oom killed",
	})
	if err != nil || failed.Status != StatusDead {
		t.Fatalf("expected dead (DLQ) status, got %+v err=%v", failed, err)
	}
}
