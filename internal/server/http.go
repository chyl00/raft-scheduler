package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"raft-scheduler/internal/metrics"
	"raft-scheduler/internal/scheduler"
)

const forwardedHeader = "X-Raft-Forwarded"

// HTTPServer exposes the external HTTP JSON API, health checks, and Prometheus metrics.
type HTTPServer struct {
	sched       *scheduler.Scheduler
	metrics     *metrics.Registry
	logger      *slog.Logger
	peerHTTP    []string
	proxyClient *http.Client
	mux         *http.ServeMux
}

// NewHTTPServer builds the HTTP JSON gateway attached to a Scheduler node.
func NewHTTPServer(sched *scheduler.Scheduler, reg *metrics.Registry, peerHTTP []string, logger *slog.Logger) *HTTPServer {
	if reg == nil {
		reg = metrics.NewRegistry()
	}
	if logger == nil {
		logger = slog.Default()
	}
	cp := make([]string, len(peerHTTP))
	copy(cp, peerHTTP)
	hs := &HTTPServer{
		sched:       sched,
		metrics:     reg,
		logger:      logger,
		peerHTTP:    cp,
		proxyClient: &http.Client{Timeout: 5 * time.Second},
		mux:         http.NewServeMux(),
	}
	hs.registerRoutes()
	return hs
}

func (h *HTTPServer) Handler() http.Handler {
	return h.mux
}

func (h *HTTPServer) registerRoutes() {
	h.mux.HandleFunc("GET /healthz", h.handleHealthz)
	h.mux.HandleFunc("GET /readyz", h.handleReadyz)
	h.mux.HandleFunc("GET /metrics", h.handleMetrics)
	h.mux.HandleFunc("GET /v1/cluster/status", h.handleClusterStatus)

	h.mux.HandleFunc("POST /v1/tasks", h.handleEnqueue)
	h.mux.HandleFunc("GET /v1/tasks", h.handleListTasks)
	h.mux.HandleFunc("GET /v1/tasks/{id}", h.handleGetTask)
	h.mux.HandleFunc("POST /v1/tasks/{id}/cancel", h.handleCancel)
	h.mux.HandleFunc("POST /v1/tasks/{id}/heartbeat", h.handleHeartbeat)
	h.mux.HandleFunc("POST /v1/tasks/{id}/ack", h.handleAck)
	h.mux.HandleFunc("POST /v1/tasks/{id}/fail", h.handleFail)

	h.mux.HandleFunc("POST /v1/queues/{queue}/claim", h.handleClaim)
	h.mux.HandleFunc("GET /v1/queues/stats", h.handleQueueStats)

	h.mux.HandleFunc("POST /v1/workers/register", h.handleRegisterWorker)
	h.mux.HandleFunc("GET /v1/workers", h.handleListWorkers)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func (h *HTTPServer) forwardToLeader(w http.ResponseWriter, r *http.Request, body []byte) bool {
	if r.Header.Get(forwardedHeader) == "1" {
		return false
	}
	stats := h.sched.ClusterStats()
	lid := int(stats.LeaderID)
	if lid < 0 || lid >= len(h.peerHTTP) || lid == int(stats.ID) {
		return false
	}
	base := strings.TrimRight(h.peerHTTP[lid], "/")
	if !strings.HasPrefix(base, "http://") && !strings.HasPrefix(base, "https://") {
		base = "http://" + base
	}
	target := base + r.URL.RequestURI()
	req, err := http.NewRequestWithContext(r.Context(), r.Method, target, bytes.NewReader(body))
	if err != nil {
		return false
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(forwardedHeader, "1")
	resp, err := h.proxyClient.Do(req)
	if err != nil {
		h.logger.Warn("forward to leader failed", "leader_id", lid, "target", target, "err", err)
		return false
	}
	defer resp.Body.Close()
	h.metrics.ForwardedReqs.Add(1)
	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
	return true
}

func (h *HTTPServer) handleWriteError(w http.ResponseWriter, r *http.Request, body []byte, err error) {
	switch {
	case errors.Is(err, scheduler.ErrNotLeader):
		if h.forwardToLeader(w, r, body) {
			return
		}
		stats := h.sched.ClusterStats()
		leaderAddr := ""
		if int(stats.LeaderID) >= 0 && int(stats.LeaderID) < len(h.peerHTTP) {
			leaderAddr = h.peerHTTP[stats.LeaderID]
		}
		writeJSON(w, http.StatusMisdirectedRequest, map[string]any{
			"error":       err.Error(),
			"leader_id":   stats.LeaderID,
			"leader_addr": leaderAddr,
		})
	case errors.Is(err, scheduler.ErrTaskNotFound):
		writeErr(w, http.StatusNotFound, err.Error())
	case errors.Is(err, scheduler.ErrFencingMismatch), errors.Is(err, scheduler.ErrInvalidTransition):
		writeErr(w, http.StatusConflict, err.Error())
	case errors.Is(err, scheduler.ErrQueueEmpty):
		writeErr(w, http.StatusNotFound, err.Error())
	case errors.Is(err, scheduler.ErrTimeout):
		writeErr(w, http.StatusGatewayTimeout, err.Error())
	default:
		writeErr(w, http.StatusInternalServerError, err.Error())
	}
}

func readBody(r *http.Request) ([]byte, error) {
	defer r.Body.Close()
	return io.ReadAll(io.LimitReader(r.Body, 4<<20))
}

func (h *HTTPServer) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *HTTPServer) handleReadyz(w http.ResponseWriter, _ *http.Request) {
	st := h.sched.ClusterStats()
	if st.LeaderID < 0 && st.Role != "leader" {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "no_leader", "raft": st})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "ready", "raft": st})
}

func (h *HTTPServer) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	node := h.sched.ClusterStats()
	qstats, _ := h.sched.Stats()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	h.metrics.WritePrometheus(w, node, qstats)
}

func (h *HTTPServer) handleClusterStatus(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"raft":       h.sched.ClusterStats(),
		"peer_http":  h.peerHTTP,
		"is_leader":  h.sched.IsLeader(),
	})
}

func (h *HTTPServer) handleEnqueue(w http.ResponseWriter, r *http.Request) {
	body, err := readBody(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	var req scheduler.EnqueueRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json: "+err.Error())
		return
	}
	task, err := h.sched.Enqueue(r.Context(), req)
	if err != nil {
		if !errors.Is(err, scheduler.ErrNotLeader) {
			h.metrics.EnqueueErr.Add(1)
		}
		h.handleWriteError(w, r, body, err)
		return
	}
	h.metrics.EnqueueOK.Add(1)
	writeJSON(w, http.StatusCreated, task)
}

func (h *HTTPServer) handleListTasks(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit := 100
	if l := q.Get("limit"); l != "" {
		if parsed, err := strconv.Atoi(l); err == nil && parsed > 0 {
			limit = parsed
		}
	}
	tasks, err := h.sched.ListTasks(q.Get("queue"), q.Get("status"), limit)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"tasks": tasks, "count": len(tasks)})
}

func (h *HTTPServer) handleGetTask(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	task, err := h.sched.GetTask(id)
	if err != nil {
		h.handleWriteError(w, r, nil, err)
		return
	}
	writeJSON(w, http.StatusOK, task)
}

func (h *HTTPServer) handleCancel(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	task, err := h.sched.Cancel(r.Context(), id)
	if err != nil {
		h.handleWriteError(w, r, nil, err)
		return
	}
	h.metrics.CancelOK.Add(1)
	writeJSON(w, http.StatusOK, task)
}

func (h *HTTPServer) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	body, err := readBody(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	var req scheduler.HeartbeatRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json: "+err.Error())
		return
	}
	req.TaskID = r.PathValue("id")
	task, err := h.sched.Heartbeat(r.Context(), req)
	if err != nil {
		h.handleWriteError(w, r, body, err)
		return
	}
	h.metrics.HeartbeatOK.Add(1)
	writeJSON(w, http.StatusOK, task)
}

func (h *HTTPServer) handleAck(w http.ResponseWriter, r *http.Request) {
	body, err := readBody(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	var req scheduler.AckRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json: "+err.Error())
		return
	}
	req.TaskID = r.PathValue("id")
	task, err := h.sched.Ack(r.Context(), req)
	if err != nil {
		h.handleWriteError(w, r, body, err)
		return
	}
	h.metrics.AckOK.Add(1)
	writeJSON(w, http.StatusOK, task)
}

func (h *HTTPServer) handleFail(w http.ResponseWriter, r *http.Request) {
	body, err := readBody(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	var req scheduler.FailRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json: "+err.Error())
		return
	}
	req.TaskID = r.PathValue("id")
	task, err := h.sched.Fail(r.Context(), req)
	if err != nil {
		h.handleWriteError(w, r, body, err)
		return
	}
	h.metrics.FailOK.Add(1)
	writeJSON(w, http.StatusOK, task)
}

func (h *HTTPServer) handleClaim(w http.ResponseWriter, r *http.Request) {
	body, err := readBody(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	var req scheduler.ClaimRequest
	if len(bytes.TrimSpace(body)) > 0 {
		if err := json.Unmarshal(body, &req); err != nil {
			writeErr(w, http.StatusBadRequest, "invalid json: "+err.Error())
			return
		}
	}
	req.Queue = r.PathValue("queue")
	task, err := h.sched.Claim(r.Context(), req)
	if err != nil {
		if errors.Is(err, scheduler.ErrQueueEmpty) {
			h.metrics.ClaimEmpty.Add(1)
		}
		h.handleWriteError(w, r, body, err)
		return
	}
	h.metrics.ClaimOK.Add(1)
	writeJSON(w, http.StatusOK, task)
}

func (h *HTTPServer) handleQueueStats(w http.ResponseWriter, _ *http.Request) {
	stats, err := h.sched.Stats()
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"queues": stats})
}

func (h *HTTPServer) handleRegisterWorker(w http.ResponseWriter, r *http.Request) {
	body, err := readBody(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	var info scheduler.WorkerInfo
	if err := json.Unmarshal(body, &info); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json: "+err.Error())
		return
	}
	if err := h.sched.RegisterWorker(r.Context(), info); err != nil {
		h.handleWriteError(w, r, body, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "registered", "worker_id": info.ID})
}

func (h *HTTPServer) handleListWorkers(w http.ResponseWriter, _ *http.Request) {
	workers, err := h.sched.ListWorkers()
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"workers": workers, "count": len(workers)})
}
