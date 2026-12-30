package main

import (
	"context"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"raft-scheduler/internal/consensus"
	"raft-scheduler/internal/metrics"
	"raft-scheduler/internal/scheduler"
	"raft-scheduler/internal/server"
	"raft-scheduler/internal/storage"
)

func main() {
	id := flag.Int("id", 0, "node id (0-indexed)")
	raftAddr := flag.String("raft-addr", ":9000", "gRPC Raft listen address")
	httpAddr := flag.String("http-addr", ":8080", "HTTP JSON API listen address")
	peersCSV := flag.String("peers", "127.0.0.1:9000", "comma-separated Raft gRPC addresses ordered by node id")
	httpPeersCSV := flag.String("http-peers", "http://127.0.0.1:8080", "comma-separated HTTP API addresses ordered by node id")
	dataDir := flag.String("data-dir", "./data/node-0", "BadgerDB data directory")
	leaseSec := flag.Int64("lease-seconds", 30, "default task lease seconds")
	reaperInterval := flag.Duration("reaper-interval", time.Second, "leader reaper patrol interval")
	snapInterval := flag.Int64("snapshot-interval", 500, "entries between Raft snapshots")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})).
		With("node_id", *id)
	slog.SetDefault(logger)

	peers := splitCSV(*peersCSV)
	httpPeers := splitCSV(*httpPeersCSV)
	if *id < 0 || *id >= len(peers) {
		logger.Error("invalid node id for peer list", "peers", peers)
		os.Exit(1)
	}

	store, err := storage.OpenBadger(*dataDir)
	if err != nil {
		logger.Error("failed to open BadgerDB", "dir", *dataDir, "err", err)
		os.Exit(1)
	}
	defer func() {
		if err := store.Close(); err != nil {
			logger.Warn("badger close error", "err", err)
		}
	}()

	applyCh := make(chan consensus.ApplyMsg, 512)
	transport := consensus.NewGRPCTransport(peers)
	defer transport.Close()

	rf, err := consensus.NewRaft(len(peers), *id, store, transport, applyCh)
	if err != nil {
		logger.Error("failed to initialize Raft", "err", err)
		os.Exit(1)
	}
	defer rf.Kill()

	cfg := scheduler.DefaultConfig()
	cfg.DefaultLeaseSeconds = *leaseSec
	cfg.ReaperInterval = *reaperInterval
	cfg.SnapshotIntervalEntries = *snapInterval

	sched := scheduler.New(cfg, rf, store, applyCh)
	sched.Start()
	defer sched.Stop()

	// Start internal Raft gRPC server
	lis, err := net.Listen("tcp", *raftAddr)
	if err != nil {
		logger.Error("failed to listen on raft addr", "addr", *raftAddr, "err", err)
		os.Exit(1)
	}
	grpcSrv := grpc.NewServer()
	consensus.RegisterRaftService(grpcSrv, rf)
	go func() {
		logger.Info("raft gRPC server listening", "addr", *raftAddr, "peers", peers)
		if err := grpcSrv.Serve(lis); err != nil {
			logger.Error("raft gRPC serve failed", "err", err)
		}
	}()
	defer grpcSrv.GracefulStop()

	// Start external HTTP JSON server
	reg := metrics.NewRegistry()
	httpSrv := &http.Server{
		Addr:    *httpAddr,
		Handler: server.NewHTTPServer(sched, reg, httpPeers, logger).Handler(),
	}
	go func() {
		logger.Info("scheduler HTTP API listening", "addr", *httpAddr)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("HTTP serve failed", "err", err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigCh
	logger.Info("shutting down", "signal", sig.String())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(ctx)
}

func splitCSV(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
