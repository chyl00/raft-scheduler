package server

import (
	"bytes"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"raft-scheduler/internal/consensus"
	"raft-scheduler/internal/metrics"
	"raft-scheduler/internal/scheduler"
	"raft-scheduler/internal/storage"
)

func TestHTTPGatewayForwardingAndMetrics(t *testing.T) {
	const n = 3
	raftAddrs := make([]string, n)
	raftLis := make([]net.Listener, n)
	httpServers := make([]*httptest.Server, n)
	httpAddrs := make([]string, n)
	scheds := make([]*scheduler.Scheduler, n)
	rafts := make([]*consensus.Raft, n)
	transports := make([]*consensus.GRPCTransport, n)
	stores := make([]*storage.BadgerStore, n)
	grpcSrvs := make([]*grpc.Server, n)

	for i := 0; i < n; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen %d: %v", i, err)
		}
		raftLis[i] = l
		raftAddrs[i] = l.Addr().String()
		s, err := storage.OpenBadger(filepath.Join(t.TempDir(), "db"))
		if err != nil {
			t.Fatalf("badger %d: %v", i, err)
		}
		stores[i] = s
	}

	// Pre-create placeholder HTTP servers so each node knows all peer URLs.
	regs := make([]*metrics.Registry, n)
	for i := 0; i < n; i++ {
		httpServers[i] = httptest.NewUnstartedServer(nil)
		httpAddrs[i] = "http://" + httpServers[i].Listener.Addr().String()
		regs[i] = metrics.NewRegistry()
	}

	for i := 0; i < n; i++ {
		applyCh := make(chan consensus.ApplyMsg, 128)
		transports[i] = consensus.NewGRPCTransport(raftAddrs)
		rf, err := consensus.NewRaft(n, i, stores[i], transports[i], applyCh)
		if err != nil {
			t.Fatalf("raft %d: %v", i, err)
		}
		rafts[i] = rf
		cfg := scheduler.DefaultConfig()
		cfg.ReaperInterval = 10 * time.Second
		sc := scheduler.New(cfg, rf, stores[i], applyCh)
		sc.Start()
		scheds[i] = sc

		gs := grpc.NewServer()
		consensus.RegisterRaftService(gs, rf)
		grpcSrvs[i] = gs
		go func(srv *grpc.Server, l net.Listener) { _ = srv.Serve(l) }(gs, raftLis[i])

		hs := NewHTTPServer(sc, regs[i], httpAddrs, nil)
		httpServers[i].Config.Handler = hs.Handler()
		httpServers[i].Start()
	}

	t.Cleanup(func() {
		for i := 0; i < n; i++ {
			httpServers[i].Close()
			scheds[i].Stop()
			rafts[i].Kill()
			grpcSrvs[i].Stop()
			_ = transports[i].Close()
			_ = stores[i].Close()
		}
	})

	// Wait for leader election
	leaderIdx := -1
	followerIdx := -1
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for i, sc := range scheds {
			if sc.IsLeader() {
				leaderIdx = i
			} else {
				followerIdx = i
			}
		}
		if leaderIdx >= 0 && followerIdx >= 0 {
			break
		}
		time.Sleep(40 * time.Millisecond)
	}
	if leaderIdx < 0 {
		t.Fatal("no leader elected")
	}

	// Send enqueue to a FOLLOWER -> must transparently forward to leader and return 201!
	enqBody := `{"queue":"default","type":"demo","payload":"hi","priority":50}`
	resp, err := http.Post(httpAddrs[followerIdx]+"/v1/tasks", "application/json", strings.NewReader(enqBody))
	if err != nil {
		t.Fatalf("follower enqueue POST: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		raw, _ := io.ReadAll(resp.Body)
		t.Fatalf("expected 201 from forwarded enqueue, got %d: %s", resp.StatusCode, raw)
	}
	var task scheduler.Task
	if err := json.NewDecoder(resp.Body).Decode(&task); err != nil {
		t.Fatalf("decode task: %v", err)
	}

	// Claim on leader
	claimResp, err := http.Post(httpAddrs[leaderIdx]+"/v1/queues/default/claim", "application/json", bytes.NewReader([]byte(`{"worker_id":"w-http"}`)))
	if err != nil || claimResp.StatusCode != http.StatusOK {
		t.Fatalf("claim failed: resp=%v err=%v", claimResp, err)
	}
	var claimed scheduler.Task
	_ = json.NewDecoder(claimResp.Body).Decode(&claimed)
	claimResp.Body.Close()
	if claimed.ID != task.ID {
		t.Fatalf("expected task %s, got %s", task.ID, claimed.ID)
	}

	// Ack on follower (forwarded again!)
	ackBody, _ := json.Marshal(scheduler.AckRequest{WorkerID: "w-http", AttemptToken: claimed.AttemptToken, Result: "ok"})
	ackResp, err := http.Post(httpAddrs[followerIdx]+"/v1/tasks/"+task.ID+"/ack", "application/json", bytes.NewReader(ackBody))
	if err != nil || ackResp.StatusCode != http.StatusOK {
		t.Fatalf("ack failed: resp=%v err=%v", ackResp, err)
	}
	ackResp.Body.Close()

	// Check Prometheus metrics on leader
	mResp, err := http.Get(httpAddrs[leaderIdx] + "/metrics")
	if err != nil {
		t.Fatalf("metrics GET: %v", err)
	}
	mRaw, _ := io.ReadAll(mResp.Body)
	mResp.Body.Close()
	mText := string(mRaw)
	for _, want := range []string{"raft_node_is_leader", "raft_scheduler_enqueue_total{status=\"ok\"} 1", "raft_scheduler_ack_total 1", "raft_scheduler_queue_tasks{queue=\"default\",status=\"succeeded\"} 1"} {
		if !strings.Contains(mText, want) {
			t.Fatalf("metrics missing %q:\n%s", want, mText)
		}
	}
}
