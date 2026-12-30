package scheduler

import (
	"context"
	"net"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"raft-scheduler/internal/consensus"
	"raft-scheduler/internal/storage"
)

func startBenchNode(b *testing.B) (*Scheduler, func()) {
	b.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	store, err := storage.OpenBadger(filepath.Join(b.TempDir(), "db"))
	if err != nil {
		b.Fatal(err)
	}
	applyCh := make(chan consensus.ApplyMsg, 512)
	transport := consensus.NewGRPCTransport([]string{lis.Addr().String()})
	rf, err := consensus.NewRaft(1, 0, store, transport, applyCh)
	if err != nil {
		b.Fatal(err)
	}
	cfg := DefaultConfig()
	cfg.ReaperInterval = time.Minute
	cfg.SnapshotIntervalEntries = 10000
	sc := New(cfg, rf, store, applyCh)
	sc.Start()

	gs := grpc.NewServer()
	consensus.RegisterRaftService(gs, rf)
	go func() { _ = gs.Serve(lis) }()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if sc.IsLeader() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	cleanup := func() {
		sc.Stop()
		rf.Kill()
		gs.Stop()
		_ = transport.Close()
		_ = store.Close()
	}
	return sc, cleanup
}

func BenchmarkEnqueueSingleNode(b *testing.B) {
	sc, cleanup := startBenchNode(b)
	defer cleanup()
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := sc.Enqueue(ctx, EnqueueRequest{
			Queue:   "bench",
			Type:    "noop",
			Payload: `{"ok":true}`,
		}); err != nil {
			b.Fatalf("enqueue: %v", err)
		}
	}
}

func BenchmarkFullLifecycleSingleNode(b *testing.B) {
	sc, cleanup := startBenchNode(b)
	defer cleanup()
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := sc.Enqueue(ctx, EnqueueRequest{
			Queue:   "bench",
			Type:    "noop",
			Payload: `{"ok":true}`,
		}); err != nil {
			b.Fatalf("enqueue: %v", err)
		}
		claimed, err := sc.Claim(ctx, ClaimRequest{
			Queue:        "bench",
			WorkerID:     "bench-w",
			LeaseSeconds: 30,
		})
		if err != nil {
			b.Fatalf("claim: %v", err)
		}
		if _, err := sc.Ack(ctx, AckRequest{
			TaskID:       claimed.ID,
			WorkerID:     "bench-w",
			AttemptToken: claimed.AttemptToken,
		}); err != nil {
			b.Fatalf("ack: %v", err)
		}
	}
}
