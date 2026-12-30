package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"raft-scheduler/internal/scheduler"
)

func main() {
	workerID := flag.String("id", "worker-1", "unique worker id")
	endpointsCSV := flag.String("endpoints", "http://127.0.0.1:8080", "comma-separated scheduler HTTP endpoints")
	queue := flag.String("queue", "default", "queue to consume")
	pollInterval := flag.Duration("poll-interval", 500*time.Millisecond, "poll interval when queue is empty")
	leaseSec := flag.Int64("lease-seconds", 15, "task lease seconds")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("worker_id", *workerID, "queue", *queue)
	endpoints := splitCSV(*endpointsCSV)
	client := &http.Client{Timeout: 5 * time.Second}
	host, _ := os.Hostname()

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	register := func() {
		body, _ := json.Marshal(scheduler.WorkerInfo{
			ID:          *workerID,
			Hostname:    host,
			Queues:      []string{*queue},
			Concurrency: 1,
		})
		for _, ep := range endpoints {
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, ep+"/v1/workers/register", bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			resp, err := client.Do(req)
			if err == nil {
				resp.Body.Close()
				if resp.StatusCode < 300 {
					return
				}
			}
		}
	}

	register()
	logger.Info("worker started", "endpoints", endpoints)

	epIdx := 0
	heartbeatTicker := time.NewTicker(10 * time.Second)
	defer heartbeatTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			logger.Info("worker stopping")
			return
		case <-heartbeatTicker.C:
			go register()
		default:
		}

		ep := endpoints[epIdx%len(endpoints)]
		epIdx++

		task, err := claimTask(ctx, client, ep, *queue, *workerID, *leaseSec)
		if err != nil || task == nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(*pollInterval):
			}
			continue
		}

		logger.Info("claimed task", "task_id", task.ID, "type", task.Type, "attempt", task.Attempts, "token", task.AttemptToken)
		time.Sleep(150 * time.Millisecond) // simulated work

		if err := ackTask(ctx, client, ep, task, *workerID); err != nil {
			logger.Warn("ack failed", "task_id", task.ID, "err", err)
		} else {
			logger.Info("task succeeded", "task_id", task.ID)
		}
	}
}

func claimTask(ctx context.Context, c *http.Client, ep, queue, workerID string, leaseSec int64) (*scheduler.Task, error) {
	body, _ := json.Marshal(scheduler.ClaimRequest{
		Queue:        queue,
		WorkerID:     workerID,
		LeaseSeconds: leaseSec,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, fmt.Sprintf("%s/v1/queues/%s/claim", ep, queue), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, nil
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %d", resp.StatusCode)
	}
	var task scheduler.Task
	if err := json.NewDecoder(resp.Body).Decode(&task); err != nil {
		return nil, err
	}
	return &task, nil
}

func ackTask(ctx context.Context, c *http.Client, ep string, task *scheduler.Task, workerID string) error {
	body, _ := json.Marshal(scheduler.AckRequest{
		TaskID:       task.ID,
		WorkerID:     workerID,
		AttemptToken: task.AttemptToken,
		Result:       "completed by " + workerID,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, fmt.Sprintf("%s/v1/tasks/%s/ack", ep, task.ID), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("ack status %d", resp.StatusCode)
	}
	return nil
}

func splitCSV(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimRight(strings.TrimSpace(p), "/"); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
