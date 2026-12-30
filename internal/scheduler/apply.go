package scheduler

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/dgraph-io/badger/v4"
)

func loadTaskTxn(txn *badger.Txn, id string) (*Task, error) {
	item, err := txn.Get(taskKey(id))
	if errors.Is(err, badger.ErrKeyNotFound) {
		return nil, ErrTaskNotFound
	}
	if err != nil {
		return nil, err
	}
	var t Task
	err = item.Value(func(val []byte) error {
		return json.Unmarshal(val, &t)
	})
	if err != nil {
		return nil, err
	}
	return &t, nil
}

func saveTaskTxn(txn *badger.Txn, t *Task) error {
	b, err := json.Marshal(t)
	if err != nil {
		return err
	}
	return txn.Set(taskKey(t.ID), b)
}

func nextSeqTxn(txn *badger.Txn) (uint64, error) {
	var cur uint64
	item, err := txn.Get(keyMetaSeq)
	if err == nil {
		err = item.Value(func(val []byte) error {
			parsed, perr := strconv.ParseUint(string(val), 10, 64)
			if perr != nil {
				return perr
			}
			cur = parsed
			return nil
		})
		if err != nil {
			return 0, err
		}
	} else if !errors.Is(err, badger.ErrKeyNotFound) {
		return 0, err
	}
	cur++
	if err := txn.Set(keyMetaSeq, []byte(strconv.FormatUint(cur, 10))); err != nil {
		return 0, err
	}
	return cur, nil
}

func (s *Scheduler) applyCommand(index int64, cmd Command) ApplyResult {
	var res ApplyResult
	err := s.store.DB().Update(func(txn *badger.Txn) error {
		if err := txn.Set(keyMetaApplied, []byte(strconv.FormatInt(index, 10))); err != nil {
			return err
		}
		switch cmd.Op {
		case OpEnqueue:
			res = s.applyEnqueue(txn, cmd.Enqueue, cmd.NowUnix)
		case OpClaim:
			res = s.applyClaim(txn, cmd.Claim, cmd.NowUnix)
		case OpHeartbeat:
			res = s.applyHeartbeat(txn, cmd.Beat, cmd.NowUnix)
		case OpAck:
			res = s.applyAck(txn, cmd.Ack, cmd.NowUnix)
		case OpFail:
			res = s.applyFail(txn, cmd.Fail, cmd.NowUnix)
		case OpCancel:
			res = s.applyCancel(txn, cmd.TaskID, cmd.NowUnix)
		case OpReap:
			res = s.applyReap(txn, cmd.NowUnix, cmd.Limit)
		case OpPromoteDelayed:
			res = s.applyPromoteDelayed(txn, cmd.NowUnix, cmd.Limit)
		case OpGC:
			res = s.applyGC(txn, cmd.Cutoff, cmd.Limit)
		case OpRegisterWorker:
			res = s.applyRegisterWorker(txn, cmd.Worker, cmd.NowUnix)
		default:
			res = ApplyResult{Err: fmt.Errorf("scheduler: unknown op %q", cmd.Op)}
		}
		return nil
	})
	if err != nil {
		return ApplyResult{Err: err}
	}
	return res
}

func (s *Scheduler) applyEnqueue(txn *badger.Txn, req *EnqueueRequest, now int64) ApplyResult {
	if req == nil {
		return ApplyResult{Err: fmt.Errorf("scheduler: nil enqueue request")}
	}
	if req.IdempotencyKey != "" {
		item, err := txn.Get(dedupKey(req.IdempotencyKey))
		if err == nil {
			var existingID string
			_ = item.Value(func(val []byte) error {
				existingID = string(val)
				return nil
			})
			if existingID != "" {
				if existing, lerr := loadTaskTxn(txn, existingID); lerr == nil {
					return ApplyResult{Task: existing}
				}
			}
		} else if !errors.Is(err, badger.ErrKeyNotFound) {
			return ApplyResult{Err: err}
		}
	}

	seq, err := nextSeqTxn(txn)
	if err != nil {
		return ApplyResult{Err: err}
	}
	queue := req.Queue
	if queue == "" {
		queue = "default"
	}
	id := req.ID
	if id == "" {
		id = fmt.Sprintf("task-%d", seq)
	} else {
		if existing, err := loadTaskTxn(txn, id); err == nil {
			return ApplyResult{Task: existing}
		}
	}

	maxRetries := req.MaxRetries
	if maxRetries <= 0 {
		maxRetries = s.cfg.DefaultMaxRetries
	}
	leaseSec := req.LeaseSeconds
	if leaseSec <= 0 {
		leaseSec = s.cfg.DefaultLeaseSeconds
	}
	runAt := now
	status := StatusPending
	if req.DelaySeconds > 0 {
		runAt = now + req.DelaySeconds
		status = StatusDelayed
	}

	t := &Task{
		ID:             id,
		Queue:          queue,
		Type:           req.Type,
		Payload:        req.Payload,
		Status:         status,
		Priority:       clampPriority(req.Priority),
		MaxRetries:     maxRetries,
		LeaseSeconds:   leaseSec,
		RunAtUnix:      runAt,
		CreatedAtUnix:  now,
		UpdatedAtUnix:  now,
		IdempotencyKey: req.IdempotencyKey,
		Seq:            seq,
	}

	if err := saveTaskTxn(txn, t); err != nil {
		return ApplyResult{Err: err}
	}
	if status == StatusDelayed {
		if err := txn.Set(delayedKey(t.RunAtUnix, t.ID), []byte(t.Queue)); err != nil {
			return ApplyResult{Err: err}
		}
	} else {
		if err := txn.Set(pendingKey(t.Queue, t.Priority, t.Seq), []byte(t.ID)); err != nil {
			return ApplyResult{Err: err}
		}
	}
	if req.IdempotencyKey != "" {
		if err := txn.Set(dedupKey(req.IdempotencyKey), []byte(t.ID)); err != nil {
			return ApplyResult{Err: err}
		}
	}
	return ApplyResult{Task: t}
}

func (s *Scheduler) applyClaim(txn *badger.Txn, req *ClaimRequest, now int64) ApplyResult {
	if req == nil {
		return ApplyResult{Err: fmt.Errorf("scheduler: nil claim request")}
	}
	queue := req.Queue
	if queue == "" {
		queue = "default"
	}
	prefix := pendingQueuePrefix(queue)
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefix
	it := txn.NewIterator(opts)
	defer it.Close()

	var pKey []byte
	var taskID string
	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		item := it.Item()
		pKey = item.KeyCopy(nil)
		_ = item.Value(func(val []byte) error {
			taskID = string(val)
			return nil
		})
		break
	}
	if taskID == "" {
		return ApplyResult{Err: ErrQueueEmpty}
	}
	if err := txn.Delete(pKey); err != nil {
		return ApplyResult{Err: err}
	}

	t, err := loadTaskTxn(txn, taskID)
	if err != nil {
		return ApplyResult{Err: err}
	}
	leaseSec := req.LeaseSeconds
	if leaseSec <= 0 {
		leaseSec = t.LeaseSeconds
	}
	if leaseSec <= 0 {
		leaseSec = s.cfg.DefaultLeaseSeconds
	}

	t.Status = StatusRunning
	t.WorkerID = req.WorkerID
	t.Attempts++
	t.AttemptToken++
	t.LeaseSeconds = leaseSec
	t.LeaseUntilUnix = now + leaseSec
	t.UpdatedAtUnix = now

	if err := saveTaskTxn(txn, t); err != nil {
		return ApplyResult{Err: err}
	}
	if err := txn.Set(runningKey(t.LeaseUntilUnix, t.ID), []byte(t.Queue)); err != nil {
		return ApplyResult{Err: err}
	}
	return ApplyResult{Task: t}
}

func (s *Scheduler) applyHeartbeat(txn *badger.Txn, req *HeartbeatRequest, now int64) ApplyResult {
	if req == nil {
		return ApplyResult{Err: fmt.Errorf("scheduler: nil heartbeat request")}
	}
	t, err := loadTaskTxn(txn, req.TaskID)
	if err != nil {
		return ApplyResult{Err: err}
	}
	if t.Status != StatusRunning || t.WorkerID != req.WorkerID || t.AttemptToken != req.AttemptToken {
		return ApplyResult{Err: ErrFencingMismatch}
	}

	_ = txn.Delete(runningKey(t.LeaseUntilUnix, t.ID))
	leaseSec := req.LeaseSeconds
	if leaseSec <= 0 {
		leaseSec = t.LeaseSeconds
	}
	if leaseSec <= 0 {
		leaseSec = s.cfg.DefaultLeaseSeconds
	}
	t.LeaseSeconds = leaseSec
	t.LeaseUntilUnix = now + leaseSec
	t.UpdatedAtUnix = now

	if err := saveTaskTxn(txn, t); err != nil {
		return ApplyResult{Err: err}
	}
	if err := txn.Set(runningKey(t.LeaseUntilUnix, t.ID), []byte(t.Queue)); err != nil {
		return ApplyResult{Err: err}
	}
	return ApplyResult{Task: t}
}

func (s *Scheduler) applyAck(txn *badger.Txn, req *AckRequest, now int64) ApplyResult {
	if req == nil {
		return ApplyResult{Err: fmt.Errorf("scheduler: nil ack request")}
	}
	t, err := loadTaskTxn(txn, req.TaskID)
	if err != nil {
		return ApplyResult{Err: err}
	}
	if t.Status != StatusRunning || t.WorkerID != req.WorkerID || t.AttemptToken != req.AttemptToken {
		return ApplyResult{Err: ErrFencingMismatch}
	}

	_ = txn.Delete(runningKey(t.LeaseUntilUnix, t.ID))
	t.Status = StatusSucceeded
	t.Result = req.Result
	t.LeaseUntilUnix = 0
	t.CompletedAtUnix = now
	t.UpdatedAtUnix = now

	if err := saveTaskTxn(txn, t); err != nil {
		return ApplyResult{Err: err}
	}
	if err := txn.Set(doneKey(now, t.ID), []byte(t.Queue)); err != nil {
		return ApplyResult{Err: err}
	}
	return ApplyResult{Task: t}
}

func (s *Scheduler) applyFail(txn *badger.Txn, req *FailRequest, now int64) ApplyResult {
	if req == nil {
		return ApplyResult{Err: fmt.Errorf("scheduler: nil fail request")}
	}
	t, err := loadTaskTxn(txn, req.TaskID)
	if err != nil {
		return ApplyResult{Err: err}
	}
	if t.Status != StatusRunning || t.WorkerID != req.WorkerID || t.AttemptToken != req.AttemptToken {
		return ApplyResult{Err: ErrFencingMismatch}
	}

	_ = txn.Delete(runningKey(t.LeaseUntilUnix, t.ID))
	t.LastError = req.Error
	t.WorkerID = ""
	t.LeaseUntilUnix = 0
	t.UpdatedAtUnix = now

	if t.Attempts >= t.MaxRetries {
		t.Status = StatusDead
		t.CompletedAtUnix = now
		if err := saveTaskTxn(txn, t); err != nil {
			return ApplyResult{Err: err}
		}
		if err := txn.Set(dlqKey(t.Queue, now, t.ID), []byte(t.ID)); err != nil {
			return ApplyResult{Err: err}
		}
		return ApplyResult{Task: t}
	}

	backoff := s.retryBackoffSeconds(t.Attempts)
	t.Status = StatusDelayed
	t.RunAtUnix = now + backoff
	if err := saveTaskTxn(txn, t); err != nil {
		return ApplyResult{Err: err}
	}
	if err := txn.Set(delayedKey(t.RunAtUnix, t.ID), []byte(t.Queue)); err != nil {
		return ApplyResult{Err: err}
	}
	return ApplyResult{Task: t}
}

func (s *Scheduler) retryBackoffSeconds(attempts int) int64 {
	base := s.cfg.RetryBackoffBaseSeconds
	if base <= 0 {
		return 0
	}
	shift := attempts - 1
	if shift < 0 {
		shift = 0
	}
	if shift > 6 {
		shift = 6
	}
	delay := base * int64(1<<shift)
	if delay > 300 {
		return 300
	}
	return delay
}

func (s *Scheduler) applyCancel(txn *badger.Txn, taskID string, now int64) ApplyResult {
	t, err := loadTaskTxn(txn, taskID)
	if err != nil {
		return ApplyResult{Err: err}
	}
	switch t.Status {
	case StatusPending:
		_ = txn.Delete(pendingKey(t.Queue, t.Priority, t.Seq))
	case StatusDelayed:
		_ = txn.Delete(delayedKey(t.RunAtUnix, t.ID))
	case StatusRunning:
		_ = txn.Delete(runningKey(t.LeaseUntilUnix, t.ID))
	case StatusSucceeded, StatusDead, StatusCanceled:
		return ApplyResult{Err: ErrInvalidTransition}
	}
	t.Status = StatusCanceled
	t.WorkerID = ""
	t.LeaseUntilUnix = 0
	t.CompletedAtUnix = now
	t.UpdatedAtUnix = now
	if err := saveTaskTxn(txn, t); err != nil {
		return ApplyResult{Err: err}
	}
	if err := txn.Set(doneKey(now, t.ID), []byte(t.Queue)); err != nil {
		return ApplyResult{Err: err}
	}
	return ApplyResult{Task: t}
}

func (s *Scheduler) applyReap(txn *badger.Txn, now int64, limit int) ApplyResult {
	if limit <= 0 {
		limit = 128
	}
	prefix := []byte(prefixRunning)
	upper := runningUpperBound(now)
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefix
	it := txn.NewIterator(opts)
	defer it.Close()

	type expiredItem struct {
		key []byte
		id  string
	}
	var expired []expiredItem
	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		item := it.Item()
		k := item.KeyCopy(nil)
		if bytes.Compare(k, upper) > 0 {
			break
		}
		parts := bytes.SplitN(k, []byte("/"), 4)
		if len(parts) < 4 {
			continue
		}
		expired = append(expired, expiredItem{key: k, id: string(parts[3])})
		if len(expired) >= limit {
			break
		}
	}

	reaped := 0
	for _, ex := range expired {
		_ = txn.Delete(ex.key)
		t, err := loadTaskTxn(txn, ex.id)
		if err != nil || t.Status != StatusRunning {
			continue
		}
		// Only reap if lease actually expired on the authoritative record
		if t.LeaseUntilUnix > now {
			continue
		}
		t.WorkerID = ""
		t.LeaseUntilUnix = 0
		t.UpdatedAtUnix = now
		t.LastError = "lease expired"
		// Bump AttemptToken so a late-arriving stale worker is fenced out
		t.AttemptToken++

		if t.Attempts >= t.MaxRetries {
			t.Status = StatusDead
			t.CompletedAtUnix = now
			_ = saveTaskTxn(txn, t)
			_ = txn.Set(dlqKey(t.Queue, now, t.ID), []byte(t.ID))
		} else {
			t.Status = StatusPending
			t.RunAtUnix = now
			_ = saveTaskTxn(txn, t)
			_ = txn.Set(pendingKey(t.Queue, t.Priority, t.Seq), []byte(t.ID))
		}
		reaped++
	}
	return ApplyResult{Count: reaped}
}

func (s *Scheduler) applyPromoteDelayed(txn *badger.Txn, now int64, limit int) ApplyResult {
	if limit <= 0 {
		limit = 128
	}
	prefix := []byte(prefixDelayed)
	upper := delayedUpperBound(now)
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefix
	it := txn.NewIterator(opts)
	defer it.Close()

	type dueItem struct {
		key []byte
		id  string
	}
	var due []dueItem
	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		item := it.Item()
		k := item.KeyCopy(nil)
		if bytes.Compare(k, upper) > 0 {
			break
		}
		parts := bytes.SplitN(k, []byte("/"), 4)
		if len(parts) < 4 {
			continue
		}
		due = append(due, dueItem{key: k, id: string(parts[3])})
		if len(due) >= limit {
			break
		}
	}

	promoted := 0
	for _, d := range due {
		_ = txn.Delete(d.key)
		t, err := loadTaskTxn(txn, d.id)
		if err != nil || t.Status != StatusDelayed {
			continue
		}
		if t.RunAtUnix > now {
			continue
		}
		t.Status = StatusPending
		t.UpdatedAtUnix = now
		_ = saveTaskTxn(txn, t)
		_ = txn.Set(pendingKey(t.Queue, t.Priority, t.Seq), []byte(t.ID))
		promoted++
	}
	return ApplyResult{Count: promoted}
}

func (s *Scheduler) applyGC(txn *badger.Txn, cutoff int64, limit int) ApplyResult {
	if limit <= 0 {
		limit = 256
	}
	prefix := []byte(prefixDone)
	upper := doneUpperBound(cutoff)
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefix
	it := txn.NewIterator(opts)
	defer it.Close()

	type doneItem struct {
		key []byte
		id  string
	}
	var expired []doneItem
	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		item := it.Item()
		k := item.KeyCopy(nil)
		if bytes.Compare(k, upper) > 0 {
			break
		}
		parts := bytes.SplitN(k, []byte("/"), 4)
		if len(parts) < 4 {
			continue
		}
		expired = append(expired, doneItem{key: k, id: string(parts[3])})
		if len(expired) >= limit {
			break
		}
	}

	deleted := 0
	for _, d := range expired {
		_ = txn.Delete(d.key)
		if t, err := loadTaskTxn(txn, d.id); err == nil {
			if t.IdempotencyKey != "" {
				_ = txn.Delete(dedupKey(t.IdempotencyKey))
			}
		}
		_ = txn.Delete(taskKey(d.id))
		deleted++
	}
	return ApplyResult{Count: deleted}
}

func (s *Scheduler) applyRegisterWorker(txn *badger.Txn, w *WorkerInfo, now int64) ApplyResult {
	if w == nil || w.ID == "" {
		return ApplyResult{Err: fmt.Errorf("scheduler: invalid worker info")}
	}
	cp := *w
	cp.LastHeartbeatUnix = now
	b, err := json.Marshal(&cp)
	if err != nil {
		return ApplyResult{Err: err}
	}
	if err := txn.Set(workerKey(cp.ID), b); err != nil {
		return ApplyResult{Err: err}
	}
	return ApplyResult{}
}
