package metrics

import (
	"fmt"
	"io"
	"sort"
	"sync/atomic"

	"raft-scheduler/internal/consensus"
	"raft-scheduler/internal/scheduler"
)

// Registry holds lock-free counters for Prometheus exposition.
type Registry struct {
	EnqueueOK     atomic.Int64
	EnqueueErr    atomic.Int64
	ClaimOK       atomic.Int64
	ClaimEmpty    atomic.Int64
	HeartbeatOK   atomic.Int64
	AckOK         atomic.Int64
	FailOK        atomic.Int64
	CancelOK      atomic.Int64
	ForwardedReqs atomic.Int64
}

func NewRegistry() *Registry {
	return &Registry{}
}

// WritePrometheus writes metrics in standard Prometheus text format (0.0.4).
func (r *Registry) WritePrometheus(w io.Writer, node consensus.NodeStats, qstats map[string]scheduler.QueueStats) {
	isLeader := 0
	if node.Role == "leader" {
		isLeader = 1
	}

	fmt.Fprintln(w, "# HELP raft_node_is_leader Whether this node currently leads the Raft group (1=leader, 0=other).")
	fmt.Fprintln(w, "# TYPE raft_node_is_leader gauge")
	fmt.Fprintf(w, "raft_node_is_leader{node_id=\"%d\"} %d\n", node.ID, isLeader)

	fmt.Fprintln(w, "# HELP raft_node_term Current Raft term.")
	fmt.Fprintln(w, "# TYPE raft_node_term gauge")
	fmt.Fprintf(w, "raft_node_term{node_id=\"%d\"} %d\n", node.ID, node.Term)

	fmt.Fprintln(w, "# HELP raft_node_commit_index Highest committed Raft log index.")
	fmt.Fprintln(w, "# TYPE raft_node_commit_index gauge")
	fmt.Fprintf(w, "raft_node_commit_index{node_id=\"%d\"} %d\n", node.ID, node.CommitIndex)

	fmt.Fprintln(w, "# HELP raft_node_last_applied Highest applied Raft log index.")
	fmt.Fprintln(w, "# TYPE raft_node_last_applied gauge")
	fmt.Fprintf(w, "raft_node_last_applied{node_id=\"%d\"} %d\n", node.ID, node.LastApplied)

	fmt.Fprintln(w, "# HELP raft_node_last_log_index Last Raft log index on this node.")
	fmt.Fprintln(w, "# TYPE raft_node_last_log_index gauge")
	fmt.Fprintf(w, "raft_node_last_log_index{node_id=\"%d\"} %d\n", node.ID, node.LastLogIndex)

	fmt.Fprintln(w, "# HELP raft_node_last_included_index Last snapshot included index.")
	fmt.Fprintln(w, "# TYPE raft_node_last_included_index gauge")
	fmt.Fprintf(w, "raft_node_last_included_index{node_id=\"%d\"} %d\n", node.ID, node.LastIncludedIndex)

	fmt.Fprintln(w, "# HELP raft_scheduler_enqueue_total Total enqueue requests handled.")
	fmt.Fprintln(w, "# TYPE raft_scheduler_enqueue_total counter")
	fmt.Fprintf(w, "raft_scheduler_enqueue_total{status=\"ok\"} %d\n", r.EnqueueOK.Load())
	fmt.Fprintf(w, "raft_scheduler_enqueue_total{status=\"err\"} %d\n", r.EnqueueErr.Load())

	fmt.Fprintln(w, "# HELP raft_scheduler_claim_total Total claim requests handled.")
	fmt.Fprintln(w, "# TYPE raft_scheduler_claim_total counter")
	fmt.Fprintf(w, "raft_scheduler_claim_total{status=\"ok\"} %d\n", r.ClaimOK.Load())
	fmt.Fprintf(w, "raft_scheduler_claim_total{status=\"empty\"} %d\n", r.ClaimEmpty.Load())

	fmt.Fprintln(w, "# HELP raft_scheduler_ack_total Total task acks handled.")
	fmt.Fprintln(w, "# TYPE raft_scheduler_ack_total counter")
	fmt.Fprintf(w, "raft_scheduler_ack_total %d\n", r.AckOK.Load())

	fmt.Fprintln(w, "# HELP raft_scheduler_fail_total Total task failures handled.")
	fmt.Fprintln(w, "# TYPE raft_scheduler_fail_total counter")
	fmt.Fprintf(w, "raft_scheduler_fail_total %d\n", r.FailOK.Load())

	fmt.Fprintln(w, "# HELP raft_scheduler_cancel_total Total task cancellations handled.")
	fmt.Fprintln(w, "# TYPE raft_scheduler_cancel_total counter")
	fmt.Fprintf(w, "raft_scheduler_cancel_total %d\n", r.CancelOK.Load())

	fmt.Fprintln(w, "# HELP raft_scheduler_heartbeat_total Total task lease heartbeats handled.")
	fmt.Fprintln(w, "# TYPE raft_scheduler_heartbeat_total counter")
	fmt.Fprintf(w, "raft_scheduler_heartbeat_total %d\n", r.HeartbeatOK.Load())

	fmt.Fprintln(w, "# HELP raft_scheduler_forwarded_requests_total Requests forwarded from follower to leader.")
	fmt.Fprintln(w, "# TYPE raft_scheduler_forwarded_requests_total counter")
	fmt.Fprintf(w, "raft_scheduler_forwarded_requests_total %d\n", r.ForwardedReqs.Load())

	fmt.Fprintln(w, "# HELP raft_scheduler_queue_tasks Number of tasks in each queue by status.")
	fmt.Fprintln(w, "# TYPE raft_scheduler_queue_tasks gauge")
	queues := make([]string, 0, len(qstats))
	for q := range qstats {
		queues = append(queues, q)
	}
	sort.Strings(queues)
	for _, q := range queues {
		st := qstats[q]
		fmt.Fprintf(w, "raft_scheduler_queue_tasks{queue=%q,status=\"pending\"} %d\n", q, st.Pending)
		fmt.Fprintf(w, "raft_scheduler_queue_tasks{queue=%q,status=\"delayed\"} %d\n", q, st.Delayed)
		fmt.Fprintf(w, "raft_scheduler_queue_tasks{queue=%q,status=\"running\"} %d\n", q, st.Running)
		fmt.Fprintf(w, "raft_scheduler_queue_tasks{queue=%q,status=\"succeeded\"} %d\n", q, st.Succeeded)
		fmt.Fprintf(w, "raft_scheduler_queue_tasks{queue=%q,status=\"dead\"} %d\n", q, st.Dead)
		fmt.Fprintf(w, "raft_scheduler_queue_tasks{queue=%q,status=\"canceled\"} %d\n", q, st.Canceled)
	}
}
