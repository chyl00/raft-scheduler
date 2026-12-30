package scheduler

import (
	"fmt"
	"strings"
)

const (
	prefixTask    = "task/"
	prefixPending = "q/pending/"
	prefixDelayed = "q/delayed/"
	prefixRunning = "q/running/"
	prefixDLQ     = "q/dlq/"
	prefixDone    = "q/done/"
	prefixDedup   = "dedup/"
	prefixWorker  = "worker/"
	prefixMeta    = "__meta__/"

	maxPriority = 9999
)

var (
	keyMetaSeq     = []byte(prefixMeta + "seq")
	keyMetaApplied = []byte(prefixMeta + "applied")
)

func taskKey(id string) []byte {
	return []byte(prefixTask + id)
}

func dedupKey(idemKey string) []byte {
	return []byte(prefixDedup + idemKey)
}

func workerKey(workerID string) []byte {
	return []byte(prefixWorker + workerID)
}

func clampPriority(p int) int {
	if p < 0 {
		return 0
	}
	if p > maxPriority {
		return maxPriority
	}
	return p
}

// pendingKey encodes inverted priority so higher priority sorts first in BadgerDB.
func pendingKey(queue string, priority int, seq uint64) []byte {
	inv := maxPriority - clampPriority(priority)
	return []byte(fmt.Sprintf("%s%s/%04d/%020d", prefixPending, queue, inv, seq))
}

func pendingQueuePrefix(queue string) []byte {
	return []byte(fmt.Sprintf("%s%s/", prefixPending, queue))
}

func delayedKey(runAtUnix int64, id string) []byte {
	if runAtUnix < 0 {
		runAtUnix = 0
	}
	return []byte(fmt.Sprintf("%s%020d/%s", prefixDelayed, runAtUnix, id))
}

func delayedUpperBound(nowUnix int64) []byte {
	if nowUnix < 0 {
		nowUnix = 0
	}
	return []byte(fmt.Sprintf("%s%020d/\xff", prefixDelayed, nowUnix))
}

func runningKey(leaseUntilUnix int64, id string) []byte {
	if leaseUntilUnix < 0 {
		leaseUntilUnix = 0
	}
	return []byte(fmt.Sprintf("%s%020d/%s", prefixRunning, leaseUntilUnix, id))
}

func runningUpperBound(nowUnix int64) []byte {
	if nowUnix < 0 {
		nowUnix = 0
	}
	return []byte(fmt.Sprintf("%s%020d/\xff", prefixRunning, nowUnix))
}

func dlqKey(queue string, failedAtUnix int64, id string) []byte {
	if failedAtUnix < 0 {
		failedAtUnix = 0
	}
	return []byte(fmt.Sprintf("%s%s/%020d/%s", prefixDLQ, queue, failedAtUnix, id))
}

func doneKey(completedAtUnix int64, id string) []byte {
	if completedAtUnix < 0 {
		completedAtUnix = 0
	}
	return []byte(fmt.Sprintf("%s%020d/%s", prefixDone, completedAtUnix, id))
}

func doneUpperBound(cutoffUnix int64) []byte {
	if cutoffUnix < 0 {
		cutoffUnix = 0
	}
	return []byte(fmt.Sprintf("%s%020d/\xff", prefixDone, cutoffUnix))
}

func isSchedulerKey(k string) bool {
	return strings.HasPrefix(k, prefixTask) ||
		strings.HasPrefix(k, prefixPending) ||
		strings.HasPrefix(k, prefixDelayed) ||
		strings.HasPrefix(k, prefixRunning) ||
		strings.HasPrefix(k, prefixDLQ) ||
		strings.HasPrefix(k, prefixDone) ||
		strings.HasPrefix(k, prefixDedup) ||
		strings.HasPrefix(k, prefixWorker) ||
		strings.HasPrefix(k, prefixMeta)
}
