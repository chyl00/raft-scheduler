package scheduler

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/dgraph-io/badger/v4"
	"raft-scheduler/internal/consensus"
	"raft-scheduler/internal/storage"
)

// Config controls scheduler defaults and background patrol intervals.
type Config struct {
	DefaultLeaseSeconds     int64
	DefaultMaxRetries       int
	RetryBackoffBaseSeconds int64
	ReaperInterval          time.Duration
	RetentionTTL            time.Duration
	SnapshotIntervalEntries int64
	CommitTimeout           time.Duration
}

// DefaultConfig returns sensible production defaults.
func DefaultConfig() Config {
	return Config{
		DefaultLeaseSeconds:     30,
		DefaultMaxRetries:       3,
		RetryBackoffBaseSeconds: 2,
		ReaperInterval:          time.Second,
		RetentionTTL:            24 * time.Hour,
		SnapshotIntervalEntries: 500,
		CommitTimeout:           3 * time.Second,
	}
}

func (c *Config) normalize() {
	def := DefaultConfig()
	if c.DefaultLeaseSeconds <= 0 {
		c.DefaultLeaseSeconds = def.DefaultLeaseSeconds
	}
	if c.DefaultMaxRetries <= 0 {
		c.DefaultMaxRetries = def.DefaultMaxRetries
	}
	if c.ReaperInterval <= 0 {
		c.ReaperInterval = def.ReaperInterval
	}
	if c.RetentionTTL <= 0 {
		c.RetentionTTL = def.RetentionTTL
	}
	if c.SnapshotIntervalEntries <= 0 {
		c.SnapshotIntervalEntries = def.SnapshotIntervalEntries
	}
	if c.CommitTimeout <= 0 {
		c.CommitTimeout = def.CommitTimeout
	}
}

// Scheduler coordinates task lifecycle operations on top of a single Raft group + BadgerDB.
type Scheduler struct {
	cfg     Config
	rf      *consensus.Raft
	store   *storage.BadgerStore
	applyCh chan consensus.ApplyMsg

	mu              sync.Mutex
	waiters         map[int64]chan ApplyResult
	lastAppliedIdx  int64
	lastSnapshotIdx int64

	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

// New creates a Scheduler attached to rf, store, and applyCh. Call Start() to begin loops.
func New(cfg Config, rf *consensus.Raft, store *storage.BadgerStore, applyCh chan consensus.ApplyMsg) *Scheduler {
	cfg.normalize()
	return &Scheduler{
		cfg:     cfg,
		rf:      rf,
		store:   store,
		applyCh: applyCh,
		waiters: make(map[int64]chan ApplyResult),
		stopCh:  make(chan struct{}),
	}
}

// Start launches the Raft apply loop and the leader-only reaper loop.
func (s *Scheduler) Start() {
	s.wg.Add(2)
	go s.applyLoop()
	go s.reaperLoop()
}

// Stop gracefully stops background goroutines.
func (s *Scheduler) Stop() {
	s.stopOnce.Do(func() {
		close(s.stopCh)
	})
	s.wg.Wait()
}

// IsLeader returns true if this node believes it currently leads the Raft group.
func (s *Scheduler) IsLeader() bool {
	_, ok := s.rf.GetState()
	return ok
}

// ClusterStats returns Raft telemetry for health/metrics endpoints.
func (s *Scheduler) ClusterStats() consensus.NodeStats {
	return s.rf.Stats()
}

func (s *Scheduler) submit(ctx context.Context, cmd Command) (ApplyResult, error) {
	if cmd.NowUnix == 0 {
		cmd.NowUnix = time.Now().Unix()
	}
	payload, err := json.Marshal(cmd)
	if err != nil {
		return ApplyResult{}, err
	}

	idx, term, isLeader := s.rf.Start(payload)
	if !isLeader {
		return ApplyResult{}, ErrNotLeader
	}

	ch := make(chan ApplyResult, 1)
	s.mu.Lock()
	s.waiters[idx] = ch
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		if cur, ok := s.waiters[idx]; ok && cur == ch {
			delete(s.waiters, idx)
		}
		s.mu.Unlock()
	}()

	timeout := s.cfg.CommitTimeout
	if deadline, ok := ctx.Deadline(); ok {
		if d := time.Until(deadline); d < timeout {
			timeout = d
		}
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case res := <-ch:
		// Guard against leadership loss overwriting the same index with another term's entry.
		if curTerm, stillLeader := s.rf.GetState(); !stillLeader || curTerm != term {
			return res, nil
		}
		return res, res.Err
	case <-timer.C:
		return ApplyResult{}, ErrTimeout
	case <-ctx.Done():
		return ApplyResult{}, ctx.Err()
	case <-s.stopCh:
		return ApplyResult{}, ErrTimeout
	}
}

func (s *Scheduler) Enqueue(ctx context.Context, req EnqueueRequest) (*Task, error) {
	res, err := s.submit(ctx, Command{Op: OpEnqueue, Enqueue: &req})
	if err != nil {
		return nil, err
	}
	return res.Task, nil
}

func (s *Scheduler) Claim(ctx context.Context, req ClaimRequest) (*Task, error) {
	res, err := s.submit(ctx, Command{Op: OpClaim, Claim: &req})
	if err != nil {
		return nil, err
	}
	return res.Task, nil
}

func (s *Scheduler) Heartbeat(ctx context.Context, req HeartbeatRequest) (*Task, error) {
	res, err := s.submit(ctx, Command{Op: OpHeartbeat, Beat: &req})
	if err != nil {
		return nil, err
	}
	return res.Task, nil
}

func (s *Scheduler) Ack(ctx context.Context, req AckRequest) (*Task, error) {
	res, err := s.submit(ctx, Command{Op: OpAck, Ack: &req})
	if err != nil {
		return nil, err
	}
	return res.Task, nil
}

func (s *Scheduler) Fail(ctx context.Context, req FailRequest) (*Task, error) {
	res, err := s.submit(ctx, Command{Op: OpFail, Fail: &req})
	if err != nil {
		return nil, err
	}
	return res.Task, nil
}

func (s *Scheduler) Cancel(ctx context.Context, taskID string) (*Task, error) {
	res, err := s.submit(ctx, Command{Op: OpCancel, TaskID: taskID})
	if err != nil {
		return nil, err
	}
	return res.Task, nil
}

func (s *Scheduler) RegisterWorker(ctx context.Context, w WorkerInfo) error {
	_, err := s.submit(ctx, Command{Op: OpRegisterWorker, Worker: &w})
	return err
}

// TriggerMaintenance runs one round of reap + promote_delayed + gc on the leader.
func (s *Scheduler) TriggerMaintenance(ctx context.Context) (reaped int, promoted int, deleted int, err error) {
	now := time.Now().Unix()
	if r, e := s.submit(ctx, Command{Op: OpReap, NowUnix: now, Limit: 128}); e != nil {
		return 0, 0, 0, e
	} else {
		reaped = r.Count
	}
	if r, e := s.submit(ctx, Command{Op: OpPromoteDelayed, NowUnix: now, Limit: 128}); e != nil {
		return reaped, 0, 0, e
	} else {
		promoted = r.Count
	}
	cutoff := now - int64(s.cfg.RetentionTTL.Seconds())
	if r, e := s.submit(ctx, Command{Op: OpGC, NowUnix: now, Cutoff: cutoff, Limit: 256}); e != nil {
		return reaped, promoted, 0, e
	} else {
		deleted = r.Count
	}
	return reaped, promoted, deleted, nil
}

// GetTask reads a task directly from local BadgerDB state.
func (s *Scheduler) GetTask(id string) (*Task, error) {
	var t *Task
	err := s.store.DB().View(func(txn *badger.Txn) error {
		var lerr error
		t, lerr = loadTaskTxn(txn, id)
		return lerr
	})
	return t, err
}

// ListTasks scans local BadgerDB task records filtered by optional queue and status.
func (s *Scheduler) ListTasks(queue, status string, limit int) ([]*Task, error) {
	if limit <= 0 {
		limit = 100
	}
	items, err := s.store.ScanPrefix([]byte(prefixTask), 0)
	if err != nil {
		return nil, err
	}
	out := make([]*Task, 0, len(items))
	for _, kv := range items {
		var t Task
		if err := json.Unmarshal(kv.Value, &t); err != nil {
			continue
		}
		if queue != "" && t.Queue != queue {
			continue
		}
		if status != "" && string(t.Status) != status {
			continue
		}
		out = append(out, &t)
		if len(out) >= limit {
			break
		}
	}
	return out, nil
}

// ListWorkers returns all registered workers from local BadgerDB state.
func (s *Scheduler) ListWorkers() ([]*WorkerInfo, error) {
	items, err := s.store.ScanPrefix([]byte(prefixWorker), 0)
	if err != nil {
		return nil, err
	}
	out := make([]*WorkerInfo, 0, len(items))
	for _, kv := range items {
		var w WorkerInfo
		if err := json.Unmarshal(kv.Value, &w); err != nil {
			continue
		}
		out = append(out, &w)
	}
	return out, nil
}

// Stats aggregates per-queue task counts from local BadgerDB state.
func (s *Scheduler) Stats() (map[string]QueueStats, error) {
	items, err := s.store.ScanPrefix([]byte(prefixTask), 0)
	if err != nil {
		return nil, err
	}
	res := make(map[string]QueueStats)
	for _, kv := range items {
		var t Task
		if err := json.Unmarshal(kv.Value, &t); err != nil {
			continue
		}
		st := res[t.Queue]
		st.Queue = t.Queue
		switch t.Status {
		case StatusPending:
			st.Pending++
		case StatusDelayed:
			st.Delayed++
		case StatusRunning:
			st.Running++
		case StatusSucceeded:
			st.Succeeded++
		case StatusDead:
			st.Dead++
		case StatusCanceled:
			st.Canceled++
		}
		res[t.Queue] = st
	}
	return res, nil
}

func (s *Scheduler) applyLoop() {
	defer s.wg.Done()
	for {
		select {
		case <-s.stopCh:
			return
		case msg, ok := <-s.applyCh:
			if !ok {
				return
			}
			if msg.SnapshotValid {
				if s.rf.CondInstallSnapshot(msg.SnapshotTerm, msg.SnapshotIndex, msg.Snapshot) {
					_ = s.restoreSnapshot(msg.Snapshot)
					s.mu.Lock()
					s.lastAppliedIdx = msg.SnapshotIndex
					s.lastSnapshotIdx = msg.SnapshotIndex
					s.mu.Unlock()
				}
				continue
			}
			if !msg.CommandValid {
				continue
			}
			var cmd Command
			var res ApplyResult
			if err := json.Unmarshal(msg.Command, &cmd); err != nil {
				res = ApplyResult{Err: fmt.Errorf("scheduler: decode command: %w", err)}
			} else {
				res = s.applyCommand(msg.CommandIndex, cmd)
			}

			s.mu.Lock()
			s.lastAppliedIdx = msg.CommandIndex
			ch, hasWaiter := s.waiters[msg.CommandIndex]
			if hasWaiter {
				delete(s.waiters, msg.CommandIndex)
			}
			needSnap := s.cfg.SnapshotIntervalEntries > 0 &&
				(msg.CommandIndex-s.lastSnapshotIdx) >= s.cfg.SnapshotIntervalEntries
			s.mu.Unlock()

			if hasWaiter {
				ch <- res
			}
			if needSnap {
				if snap, err := s.createSnapshot(); err == nil {
					s.rf.Snapshot(msg.CommandIndex, snap)
					s.mu.Lock()
					s.lastSnapshotIdx = msg.CommandIndex
					s.mu.Unlock()
				}
			}
		}
	}
}

func (s *Scheduler) reaperLoop() {
	defer s.wg.Done()
	ticker := time.NewTicker(s.cfg.ReaperInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
			if !s.IsLeader() {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), s.cfg.CommitTimeout)
			_, _, _, _ = s.TriggerMaintenance(ctx)
			cancel()
		}
	}
}

func (s *Scheduler) createSnapshot() ([]byte, error) {
	dump := make(map[string]string)
	err := s.store.DB().View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			item := it.Item()
			k := string(item.Key())
			if !isSchedulerKey(k) {
				continue
			}
			val, err := item.ValueCopy(nil)
			if err != nil {
				return err
			}
			dump[k] = string(val)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return json.Marshal(dump)
}

func (s *Scheduler) restoreSnapshot(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	var dump map[string]string
	if err := json.Unmarshal(data, &dump); err != nil {
		return err
	}
	return s.store.DB().Update(func(txn *badger.Txn) error {
		// Delete existing scheduler keys
		var toDelete [][]byte
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		for it.Rewind(); it.Valid(); it.Next() {
			k := it.Item().KeyCopy(nil)
			if isSchedulerKey(string(k)) {
				toDelete = append(toDelete, k)
			}
		}
		it.Close()
		for _, k := range toDelete {
			if err := txn.Delete(k); err != nil {
				return err
			}
		}
		for k, v := range dump {
			if err := txn.Set([]byte(k), []byte(v)); err != nil {
				return err
			}
		}
		return nil
	})
}
