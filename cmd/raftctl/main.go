package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

func main() {
	endpoint := flag.String("endpoint", "http://127.0.0.1:8080", "scheduler HTTP endpoint")
	queue := flag.String("queue", "default", "queue name")
	taskType := flag.String("type", "generic", "task type")
	payload := flag.String("payload", "{}", "task JSON payload")
	priority := flag.Int("priority", 10, "task priority")
	delay := flag.Int64("delay", 0, "delay seconds")
	idem := flag.String("idem", "", "idempotency key")
	flag.Parse()

	args := flag.Args()
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, "usage: raftctl [flags] <status|stats|enqueue|get <id>|list|cancel <id>|workers>")
		os.Exit(1)
	}

	ep := strings.TrimRight(*endpoint, "/")
	c := &http.Client{Timeout: 5 * time.Second}

	switch args[0] {
	case "status":
		doHTTP(c, http.MethodGet, ep+"/v1/cluster/status", nil)
	case "stats":
		doHTTP(c, http.MethodGet, ep+"/v1/queues/stats", nil)
	case "workers":
		doHTTP(c, http.MethodGet, ep+"/v1/workers", nil)
	case "list":
		doHTTP(c, http.MethodGet, ep+"/v1/tasks?queue="+*queue, nil)
	case "enqueue":
		body, _ := json.Marshal(map[string]any{
			"queue":           *queue,
			"type":            *taskType,
			"payload":         *payload,
			"priority":        *priority,
			"delay_seconds":   *delay,
			"idempotency_key": *idem,
		})
		doHTTP(c, http.MethodPost, ep+"/v1/tasks", body)
	case "get":
		if len(args) < 2 {
			fmt.Fprintln(os.Stderr, "missing task id")
			os.Exit(1)
		}
		doHTTP(c, http.MethodGet, ep+"/v1/tasks/"+args[1], nil)
	case "cancel":
		if len(args) < 2 {
			fmt.Fprintln(os.Stderr, "missing task id")
			os.Exit(1)
		}
		doHTTP(c, http.MethodPost, ep+"/v1/tasks/"+args[1]+"/cancel", nil)
	default:
		fmt.Fprintf(os.Stderr, "unknown command: %s\n", args[0])
		os.Exit(1)
	}
}

func doHTTP(c *http.Client, method, url string, body []byte) {
	var r io.Reader
	if body != nil {
		r = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, url, r)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.Do(req)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	fmt.Printf("%s\n", strings.TrimSpace(string(out)))
	if resp.StatusCode >= 400 {
		os.Exit(1)
	}
}
