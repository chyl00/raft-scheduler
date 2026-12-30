package scheduler

import "errors"

// TaskStatus represents the lifecycle state of a scheduled task.
type TaskStatus string

const (
	StatusPending   TaskStatus = "pending"
	StatusDelayed   TaskStatus = "delayed"
	StatusRunning   TaskStatus = "running"
	StatusSucceeded TaskStatus = "succeeded"
	StatusFailed    TaskStatus = "failed"
	StatusDead      TaskStatus = "dead"
	StatusCanceled  TaskStatus = "canceled"
)

// Domain errors returned by the scheduler engine.
var (
	ErrNotLeader         = errors.New("scheduler: not leader")
	ErrTaskNotFound      = errors.New("scheduler: task not found")
	ErrFencingMismatch   = errors.New("scheduler: stale attempt token or worker mismatch")
	ErrInvalidTransition = errors.New("scheduler: invalid task state transition")
	ErrQueueEmpty        = errors.New("scheduler: no task available")
	ErrTimeout           = errors.New("scheduler: raft commit timeout")
)

// Task is the durable record for a unit of scheduled work.
type Task struct {
	ID              string     `json:"id"`
	Queue           string     `json:"queue"`
	Type            string     `json:"type"`
	Payload         string     `json:"payload"`
	Status          TaskStatus `json:"status"`
	Priority        int        `json:"priority"`
	MaxRetries      int        `json:"max_retries"`
	Attempts        int        `json:"attempts"`
	AttemptToken    int64      `json:"attempt_token"`
	WorkerID        string     `json:"worker_id,omitempty"`
	LeaseSeconds    int64      `json:"lease_seconds"`
	LeaseUntilUnix  int64      `json:"lease_until_unix,omitempty"`
	RunAtUnix       int64      `json:"run_at_unix"`
	CreatedAtUnix   int64      `json:"created_at_unix"`
	UpdatedAtUnix   int64      `json:"updated_at_unix"`
	CompletedAtUnix int64      `json:"completed_at_unix,omitempty"`
	LastError       string     `json:"last_error,omitempty"`
	Result          string     `json:"result,omitempty"`
	IdempotencyKey  string     `json:"idempotency_key,omitempty"`
	Seq             uint64     `json:"seq"`
}

// WorkerInfo tracks registered worker capacity and liveness.
type WorkerInfo struct {
	ID                string   `json:"id"`
	Hostname          string   `json:"hostname"`
	Queues            []string `json:"queues"`
	Concurrency       int      `json:"concurrency"`
	LastHeartbeatUnix int64    `json:"last_heartbeat_unix"`
}

// QueueStats summarizes task counts by state for a queue.
type QueueStats struct {
	Queue     string `json:"queue"`
	Pending   int64  `json:"pending"`
	Delayed   int64  `json:"delayed"`
	Running   int64  `json:"running"`
	Succeeded int64  `json:"succeeded"`
	Dead      int64  `json:"dead"`
	Canceled  int64  `json:"canceled"`
}

// EnqueueRequest creates a new task (optionally delayed and idempotent).
type EnqueueRequest struct {
	ID             string `json:"id,omitempty"`
	Queue          string `json:"queue"`
	Type           string `json:"type"`
	Payload        string `json:"payload"`
	Priority       int    `json:"priority,omitempty"`
	MaxRetries     int    `json:"max_retries,omitempty"`
	LeaseSeconds   int64  `json:"lease_seconds,omitempty"`
	DelaySeconds   int64  `json:"delay_seconds,omitempty"`
	IdempotencyKey string `json:"idempotency_key,omitempty"`
}

// ClaimRequest atomically leases the highest-priority pending task for a worker.
type ClaimRequest struct {
	Queue        string `json:"queue"`
	WorkerID     string `json:"worker_id"`
	LeaseSeconds int64  `json:"lease_seconds,omitempty"`
}

// HeartbeatRequest extends the lease of a running task if the fencing token matches.
type HeartbeatRequest struct {
	TaskID       string `json:"task_id"`
	WorkerID     string `json:"worker_id"`
	AttemptToken int64  `json:"attempt_token"`
	LeaseSeconds int64  `json:"lease_seconds,omitempty"`
}

// AckRequest marks a running task as succeeded if the fencing token matches.
type AckRequest struct {
	TaskID       string `json:"task_id"`
	WorkerID     string `json:"worker_id"`
	AttemptToken int64  `json:"attempt_token"`
	Result       string `json:"result,omitempty"`
}

// FailRequest records a failure, scheduling exponential backoff retry or moving to DLQ.
type FailRequest struct {
	TaskID       string `json:"task_id"`
	WorkerID     string `json:"worker_id"`
	AttemptToken int64  `json:"attempt_token"`
	Error        string `json:"error"`
}

// OpType identifies a deterministic state machine command replicated through Raft.
type OpType string

const (
	OpEnqueue        OpType = "enqueue"
	OpClaim          OpType = "claim"
	OpHeartbeat      OpType = "heartbeat"
	OpAck            OpType = "ack"
	OpFail           OpType = "fail"
	OpCancel         OpType = "cancel"
	OpReap           OpType = "reap"
	OpPromoteDelayed OpType = "promote_delayed"
	OpGC             OpType = "gc"
	OpRegisterWorker OpType = "register_worker"
)

// Command is the deterministic payload committed to the Raft log.
type Command struct {
	Op      OpType            `json:"op"`
	NowUnix int64             `json:"now_unix"`
	TaskID  string            `json:"task_id,omitempty"`
	Enqueue *EnqueueRequest   `json:"enqueue,omitempty"`
	Claim   *ClaimRequest     `json:"claim,omitempty"`
	Beat    *HeartbeatRequest `json:"beat,omitempty"`
	Ack     *AckRequest       `json:"ack,omitempty"`
	Fail    *FailRequest      `json:"fail,omitempty"`
	Worker  *WorkerInfo       `json:"worker,omitempty"`
	Cutoff  int64             `json:"cutoff,omitempty"`
	Limit   int               `json:"limit,omitempty"`
}

// ApplyResult is delivered back to waiting leader RPC callers.
type ApplyResult struct {
	Task  *Task
	Count int
	Err   error
}
