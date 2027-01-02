package hub

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/mustaphaabiola/hydra/internal/buildinfo"
	"github.com/mustaphaabiola/hydra/internal/github"
	"github.com/mustaphaabiola/hydra/internal/protocol"
	"github.com/mustaphaabiola/hydra/internal/store"
)

type Config struct {
	AuthToken          string
	WebhookSecret      string
	DefaultRepo        string
	LeaseDuration      time.Duration
	PollInterval       time.Duration
	Logger             *log.Logger
	GitHub             github.Client
	Clock              func() time.Time
	DeploymentVerifier DeploymentVerifier
}

type Server struct {
	cfg   Config
	store *store.Store
	gh    github.Client
	log   *log.Logger

	upgrader websocket.Upgrader

	wsMu    sync.RWMutex
	conns   map[string]*wsConn
	writeMu sync.Mutex

	sseMu   sync.RWMutex
	sseSubs map[chan string]struct{}
}

type wsConn struct {
	workerID string
	conn     *websocket.Conn
	mu       sync.Mutex
}

func (c *wsConn) send(env protocol.WSEnvelope) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	_ = c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	return c.conn.WriteJSON(env)
}

func NewServer(st *store.Store, cfg Config) *Server {
	if cfg.LeaseDuration <= 0 {
		cfg.LeaseDuration = 60 * time.Second
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 5 * time.Second
	}
	logger := cfg.Logger
	if logger == nil {
		logger = log.Default()
	}
	return &Server{
		cfg:   cfg,
		store: st,
		gh:    cfg.GitHub,
		log:   logger,
		upgrader: websocket.Upgrader{
			CheckOrigin: func(r *http.Request) bool { return true },
		},
		conns:   make(map[string]*wsConn),
		sseSubs: make(map[chan string]struct{}),
	}
}

// Handler returns the HTTP handler for the Hub API and WebSocket endpoint.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealthz)
	mux.HandleFunc("/webhooks/github", s.handleGitHubWebhook)

	// Authenticated endpoints (FR-22).
	mux.Handle("/ws", s.requireAuth(http.HandlerFunc(s.handleWS)))
	mux.Handle("/api/v1/workers", s.requireAuth(http.HandlerFunc(s.handleWorkers)))
	mux.Handle("/api/v1/workers/register", s.requireAuth(http.HandlerFunc(s.handleRegisterWorker)))
	mux.Handle("/api/v1/workers/heartbeat", s.requireAuth(http.HandlerFunc(s.handleHeartbeat)))
	mux.Handle("/api/v1/workers/", s.requireAuth(http.HandlerFunc(s.handleWorkerSubroutes)))
	mux.Handle("/api/v1/config", s.requireAuth(http.HandlerFunc(s.handleConfig)))
	mux.Handle("/api/v1/tasks", s.requireAuth(http.HandlerFunc(s.handleTasks)))
	mux.Handle("/api/v1/dags", s.requireAuth(http.HandlerFunc(s.handleDAGs)))
	mux.Handle("/api/v1/tasks/claim", s.requireAuth(http.HandlerFunc(s.handleClaimTask)))
	mux.Handle("/api/v1/tasks/", s.requireAuth(http.HandlerFunc(s.handleTaskSubroutes)))
	mux.Handle("/api/v1/steers/ack", s.requireAuth(http.HandlerFunc(s.handleAckSteer)))
	s.registerV2Routes(mux)
	s.registerObjectiveRoutes(mux)
	return mux
}

func (s *Server) requireAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.AuthToken == "" {
			next.ServeHTTP(w, r)
			return
		}
		auth := r.Header.Get("Authorization")
		token := strings.TrimPrefix(auth, "Bearer ")
		if auth == token {
			// Also allow query token for WS clients if needed.
			token = r.URL.Query().Get("token")
		}
		if subtle.ConstantTimeCompare([]byte(token), []byte(s.cfg.AuthToken)) != 1 {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func readJSON(r *http.Request, dst any) error {
	defer r.Body.Close()
	return json.NewDecoder(io.LimitReader(r.Body, 4<<20)).Decode(dst)
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":      true,
		"version": buildinfo.Version,
		"commit":  buildinfo.Commit(),
		"time":    time.Now().UTC(),
	})
}

// --- WebSocket Control Channel (FR-18, FR-21, FR-23) ---

func (s *Server) handleWS(w http.ResponseWriter, r *http.Request) {
	workerID := r.URL.Query().Get("worker_id")
	if workerID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "worker_id query param required"})
		return
	}
	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	wc := &wsConn{workerID: workerID, conn: conn}
	s.wsMu.Lock()
	if old, ok := s.conns[workerID]; ok {
		_ = old.conn.Close()
	}
	s.conns[workerID] = wc
	s.wsMu.Unlock()

	defer func() {
		s.wsMu.Lock()
		if cur, ok := s.conns[workerID]; ok && cur == wc {
			delete(s.conns, workerID)
		}
		s.wsMu.Unlock()
		_ = conn.Close()
	}()

	for {
		var env protocol.WSEnvelope
		if err := conn.ReadJSON(&env); err != nil {
			return
		}
		switch env.Type {
		case protocol.WSTypePing:
			_ = wc.send(protocol.WSEnvelope{Type: protocol.WSTypePong})
		case protocol.WSTypeAckSteer:
			var req protocol.AckSteerRequest
			if json.Unmarshal(env.Payload, &req) == nil && req.SteerID > 0 {
				_ = s.store.AckSteer(r.Context(), req.SteerID, workerID)
			}
		case protocol.WSTypeHeartbeat:
			var req protocol.HeartbeatRequest
			if json.Unmarshal(env.Payload, &req) == nil {
				_, _, _ = s.store.Heartbeat(r.Context(), workerID, req.TaskID, s.cfg.LeaseDuration)
			}
		}
	}
}

func (s *Server) pushToWorker(workerID string, msgType protocol.WSMessageType, payload any) bool {
	s.wsMu.RLock()
	wc := s.conns[workerID]
	s.wsMu.RUnlock()
	if wc == nil {
		return false
	}
	b, _ := json.Marshal(payload)
	if err := wc.send(protocol.WSEnvelope{Type: msgType, Payload: b}); err != nil {
		return false
	}
	return true
}

// --- Workers ---

func (s *Server) handleWorkers(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	workers, err := s.store.ListWorkers(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"workers": workers})
}

func (s *Server) handleRegisterWorker(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	var req protocol.RegisterWorkerRequest
	if err := readJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	worker, err := s.store.RegisterWorker(r.Context(), req)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	// Agent discovery presence announcement into .vibe peer feed.
	_, _ = s.store.SendPeerMessage(r.Context(), protocol.SendPeerMessageRequest{
		From:   worker.ID,
		Source: "hub",
		To:     "*",
		Topic:  "presence",
		Body:   fmt.Sprintf("hi im here (host=%s clis=%s tags=%s)", worker.Hostname, strings.Join(worker.SupportedCLIs, ","), strings.Join(worker.Tags, ",")),
	})
	writeJSON(w, http.StatusOK, worker)
}

func (s *Server) handleWorkerSubroutes(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	rest := strings.TrimPrefix(r.URL.Path, "/api/v1/workers/")
	parts := strings.Split(strings.Trim(rest, "/"), "/")
	if len(parts) != 2 || parts[0] == "" {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown worker route"})
		return
	}
	workerID, action := parts[0], parts[1]
	switch action {
	case "pause", "resume":
		worker, err := s.store.SetWorkerPaused(r.Context(), workerID, action == "pause")
		if err != nil {
			status := http.StatusInternalServerError
			if errors.Is(err, store.ErrNotFound) {
				status = http.StatusNotFound
			}
			writeJSON(w, status, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, worker)
	case "config":
		var req protocol.WorkerConfigUpdateRequest
		if err := readJSON(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		worker, err := s.store.UpdateWorkerConfig(r.Context(), workerID, req)
		if err != nil {
			status := http.StatusInternalServerError
			if errors.Is(err, store.ErrNotFound) {
				status = http.StatusNotFound
			}
			writeJSON(w, status, map[string]string{"error": err.Error()})
			return
		}
		s.pushToWorker(workerID, protocol.WSTypeConfigUpdate, worker)
		writeJSON(w, http.StatusOK, worker)
	case "wake":
		woken := s.pushToWorker(workerID, protocol.WSTypeWake, map[string]string{"reason": "manual_wake"})
		writeJSON(w, http.StatusOK, map[string]any{"worker_id": workerID, "woken": woken})
	case "events":
		var req protocol.RecordWorkerEventRequest
		if err := readJSON(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		ev, err := s.store.RecordWorkerEvent(r.Context(), workerID, req.Kind, req.TaskID, req.Message)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusCreated, ev)
	default:
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown worker action"})
	}
}

func (s *Server) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	var req protocol.HeartbeatRequest
	if err := readJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	leaseExp, cancelTask, err := s.store.Heartbeat(r.Context(), req.WorkerID, req.TaskID, s.cfg.LeaseDuration)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, store.ErrNotFound) {
			status = http.StatusNotFound
		}
		writeJSON(w, status, map[string]string{"error": err.Error()})
		return
	}
	var pending []protocol.SteerMessage
	if req.TaskID != "" {
		pending, _ = s.store.GetPendingSteers(r.Context(), req.TaskID)
		for _, sm := range pending {
			_ = s.store.MarkSteerDelivered(r.Context(), sm.ID)
		}
	}
	writeJSON(w, http.StatusOK, protocol.HeartbeatResponse{
		OK:             true,
		LeaseExpiresAt: leaseExp,
		PendingSteers:  pending,
		CancelTask:     cancelTask,
	})
}

// --- Tasks ---

func (s *Server) handleTasks(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		tasks, err := s.store.ListTasks(r.Context())
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"tasks": tasks})
	case http.MethodPost:
		var req protocol.DispatchTaskRequest
		if err := readJSON(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if rc, err := s.store.GetRuntimeConfig(r.Context()); err == nil {
			if rc.MaxSpendUSD > 0 && rc.SpentUSD >= rc.MaxSpendUSD {
				writeJSON(w, http.StatusPaymentRequired, map[string]string{
					"error": fmt.Sprintf("global spending limit reached ($%.2f / $%.2f)", rc.SpentUSD, rc.MaxSpendUSD),
				})
				return
			}
			if rc.MaxTokens > 0 && (rc.InputTokens+rc.OutputTokens) >= rc.MaxTokens {
				writeJSON(w, http.StatusPaymentRequired, map[string]string{
					"error": fmt.Sprintf("global token limit reached (%d / %d)", rc.InputTokens+rc.OutputTokens, rc.MaxTokens),
				})
				return
			}
			if req.Model == "" && rc.DefaultModel != "" {
				req.Model = rc.DefaultModel
			}
		}
		s.applyRepoDefaults(r.Context(), &req.Repo, &req.RepoURL, &req.BaseBranch)
		s.applyDefaultTags(r.Context(), &req.RequiredTags, req.Pipeline)
		task, err := s.store.CreateTask(r.Context(), req)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		_ = s.store.AppendTranscript(r.Context(), task.ID, "commander", "user", task.Prompt)
		s.broadcastWS(protocol.WSTypeWake, map[string]string{"task_id": task.ID, "reason": "task_dispatched"})
		writeJSON(w, http.StatusCreated, task)
	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
	}
}

func (s *Server) applyRepoDefaults(ctx context.Context, repo, repoURL, baseBranch *string) {
	rc, _ := s.store.GetRuntimeConfig(ctx)
	if *repo == "" {
		if rc.Repo != "" {
			*repo = rc.Repo
		} else {
			*repo = s.cfg.DefaultRepo
		}
	}
	if *repoURL == "" {
		if rc.RepoURL != "" && (*repo == "" || *repo == rc.Repo) {
			*repoURL = rc.RepoURL
		} else if *repo != "" {
			*repoURL = "https://github.com/" + strings.Trim(*repo, "/") + ".git"
		}
	}
	if *baseBranch == "" && rc.BaseBranch != "" {
		*baseBranch = rc.BaseBranch
	}
}

func (s *Server) applyDefaultTags(ctx context.Context, requiredTags *[]string, pipeline []protocol.PipelineStage) {
	if len(*requiredTags) > 0 || len(pipeline) > 0 {
		return
	}
	if rc, err := s.store.GetRuntimeConfig(ctx); err == nil && len(rc.DefaultTags) > 0 {
		*requiredTags = append([]string(nil), rc.DefaultTags...)
	}
}

func (s *Server) handleConfig(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		rc, err := s.store.GetRuntimeConfig(r.Context())
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		if rc.Repo == "" {
			rc.Repo = s.cfg.DefaultRepo
		}
		if rc.BaseBranch == "" {
			rc.BaseBranch = "main"
		}
		writeJSON(w, http.StatusOK, rc)
	case http.MethodPost:
		var req protocol.RuntimeConfig
		if err := readJSON(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		updated, err := s.store.SetRuntimeConfig(r.Context(), req)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, updated)
	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
	}
}

func (s *Server) handleDAGs(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	var req protocol.DispatchDAGRequest
	if err := readJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	s.applyRepoDefaults(r.Context(), &req.Repo, &req.RepoURL, &req.BaseBranch)
	for i := range req.Tasks {
		s.applyDefaultTags(r.Context(), &req.Tasks[i].RequiredTags, req.Tasks[i].Pipeline)
	}
	resp, err := s.store.CreateDAG(r.Context(), req)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusCreated, resp)
}

func (s *Server) handleClaimTask(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	var req protocol.ClaimTaskRequest
	if err := readJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	task, err := s.store.ClaimNextTask(r.Context(), req.WorkerID, s.cfg.LeaseDuration)
	if err != nil {
		if errors.Is(err, store.ErrWorkerUnavailable) {
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
			return
		}
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if task == nil {
		writeJSON(w, http.StatusOK, protocol.ClaimTaskResponse{})
		return
	}
	steers, _ := s.store.GetPendingSteers(r.Context(), task.ID)
	transcript, _ := s.store.ListTranscript(r.Context(), task.ID)
	resolvedModel := task.Model
	if resolvedModel == "" {
		if wkr, err := s.store.GetWorker(r.Context(), req.WorkerID); err == nil && wkr.Model != "" {
			resolvedModel = wkr.Model
		} else if rc, err := s.store.GetRuntimeConfig(r.Context()); err == nil && rc.DefaultModel != "" {
			resolvedModel = rc.DefaultModel
		}
	}
	writeJSON(w, http.StatusOK, protocol.ClaimTaskResponse{
		Task:          task,
		PendingSteers: steers,
		Transcript:    transcript,
		Model:         resolvedModel,
	})
}

func (s *Server) handleTaskSubroutes(w http.ResponseWriter, r *http.Request) {
	trimmed := strings.TrimPrefix(r.URL.Path, "/api/v1/tasks/")
	parts := strings.Split(strings.Trim(trimmed, "/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "task id required"})
		return
	}
	taskID := parts[0]
	action := ""
	if len(parts) > 1 {
		action = parts[1]
	}

	switch action {
	case "":
		if r.Method != http.MethodGet {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		task, err := s.store.GetTask(r.Context(), taskID)
		if err != nil {
			status := http.StatusInternalServerError
			if errors.Is(err, store.ErrNotFound) {
				status = http.StatusNotFound
			}
			writeJSON(w, status, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, task)
	case "events":
		events, err := s.store.ListTaskEvents(r.Context(), taskID)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"events": events})
	case "signal":
		s.handleTaskSignal(w, r, taskID)
	case "steer":
		s.handleSteerTask(w, r, taskID)
	case "cancel":
		s.handleCancelTask(w, r, taskID)
	case "approve-merge":
		s.handleApproveMerge(w, r, taskID)
	case "handoff":
		s.handleHandoffNote(w, r, taskID)
	case "handoff-provider":
		s.handleProviderHandoff(w, r, taskID)
	case "checkpoints":
		s.handleTaskCheckpoints(w, r, taskID)
	case "transcript":
		s.handleTaskTranscript(w, r, taskID)
	case "intervene":
		s.handleInterveneTask(w, r, taskID)
	default:
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown task action"})
	}
}

func (s *Server) handleTaskSignal(w http.ResponseWriter, r *http.Request, taskID string) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	var req protocol.WorkerSignalRequest
	if err := readJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	req.TaskID = taskID

	task, err := s.ProcessSignal(r.Context(), req)
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, store.ErrNotFound) {
			status = http.StatusNotFound
		}
		writeJSON(w, status, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, task)
}

// ProcessSignal handles the 4 normalized worker signals (FR-11, FR-07, FR-08, FR-13, FR-19).
func (s *Server) ProcessSignal(ctx context.Context, req protocol.WorkerSignalRequest) (*protocol.Task, error) {
	task, err := s.store.GetTask(ctx, req.TaskID)
	if err != nil {
		return nil, err
	}

	// Attempt fencing: ignore late/stale results from expired attempts or terminal tasks.
	if req.Attempt > 0 && task.Attempt > 0 && req.Attempt != task.Attempt {
		_ = s.store.AppendEvent(ctx, task.ID, "STALE_ATTEMPT_IGNORED", req.WorkerID,
			fmt.Sprintf("ignored signal %s from expired attempt %d (current attempt %d)", req.Signal, req.Attempt, task.Attempt))
		return task, nil
	}
	if task.State.IsTerminal() {
		_ = s.store.AppendEvent(ctx, task.ID, "LATE_SIGNAL_IGNORED", req.WorkerID,
			fmt.Sprintf("ignored signal %s on terminal task (%s)", req.Signal, task.State))
		return task, nil
	}

	// Always persist branch/commit/session updates if provided.
	upd := store.TaskUpdate{}
	hasUpd := false
	if req.Branch != "" && !task.ReadOnly {
		upd.Branch = &req.Branch
		hasUpd = true
	}
	if req.CommitSHA != "" && !task.ReadOnly {
		upd.LastCommitSHA = &req.CommitSHA
		hasUpd = true
	}
	if req.SessionID != "" && !task.ReadOnly {
		upd.SessionID = &req.SessionID
		hasUpd = true
	}
	if req.Message != "" {
		upd.Summary = &req.Message
		hasUpd = true
	}
	if req.TestsRun != "" {
		upd.TestEvidence = &req.TestsRun
		hasUpd = true
	}
	if req.StructuredOutput != "" {
		upd.StructuredOutput = &req.StructuredOutput
		hasUpd = true
	}
	if len(req.ChangedFiles) > 0 && !task.ReadOnly {
		files := append([]string(nil), req.ChangedFiles...)
		upd.ChangedFiles = &files
		hasUpd = true
	}
	if hasUpd {
		if task, err = s.store.UpdateTaskFields(ctx, task.ID, upd); err != nil {
			return nil, err
		}
	}

	if req.CommitSHA != "" && (req.CheckpointReason != "" || req.Signal == protocol.SignalCooldown || req.Signal == protocol.SignalSubmitted) {
		reason := req.CheckpointReason
		if reason == "" {
			reason = strings.ToLower(string(req.Signal))
		}
		_, _ = s.store.RecordCheckpoint(ctx, protocol.TaskCheckpoint{
			TaskID:       task.ID,
			WorkerID:     req.WorkerID,
			Provider:     req.Provider,
			Branch:       nonEmpty(req.Branch, task.Branch),
			CommitSHA:    req.CommitSHA,
			Reason:       reason,
			Summary:      req.Message,
			ChangedFiles: req.ChangedFiles,
		})
	}

	if req.CostUSD > 0 || req.InputTokens > 0 || req.OutputTokens > 0 {
		_ = s.store.RecordUsage(ctx, task.ID, req.WorkerID, req.CostUSD, req.InputTokens, req.OutputTokens)
		if task.ObjectiveID != "" {
			_ = s.store.RecordObjectiveUsage(ctx, task.ObjectiveID, req.CostUSD, req.InputTokens, req.OutputTokens)
		}
	}

	if req.CheckpointError != "" {
		_ = s.store.AppendEvent(ctx, task.ID, "CHECKPOINT_FAILED", req.WorkerID, req.CheckpointError)
		_ = s.store.AppendTranscript(ctx, task.ID, nonEmpty(req.Provider, req.WorkerID), "system", "CHECKPOINT PUSH FAILED: "+req.CheckpointError)
	}

	if req.Failed {
		_ = s.store.ReleaseFiles(ctx, task.ID, nil)
		_ = s.store.AppendTranscript(ctx, task.ID, nonEmpty(req.Provider, req.WorkerID), "system", "ERROR: "+req.Message)
		s.store.RecordWorkerOutcome(ctx, req.WorkerID, false)
		if req.CheckpointError != "" {
			escMsg := fmt.Sprintf("Task failed on %s and local checkpoint push failed (%s); refusing silent requeue to prevent work loss. Original error: %s",
				req.WorkerID, req.CheckpointError, req.Message)
			t, err := s.store.TransitionTask(ctx, task.ID, protocol.TaskStateNeedsInput, req.WorkerID, escMsg)
			if err == nil {
				s.fireWorkflowEvent(ctx, "NEEDS_INPUT", map[string]string{"task_id": task.ID, "worker_id": req.WorkerID, "question": escMsg})
				s.notifySSE("checkpoint_failed")
			}
			return t, err
		}
		if req.Transient {
			if requeued, updated, rerr := s.store.RequeueForRetry(ctx, task.ID, req.WorkerID, req.Message); rerr == nil && requeued {
				s.broadcastWS(protocol.WSTypeWake, map[string]string{"task_id": task.ID, "reason": "checkpoint_retry"})
				s.notifySSE("task_retry")
				return updated, nil
			}
		}
		t, err := s.store.TransitionTask(ctx, task.ID, protocol.TaskStateFailed, req.WorkerID, req.Message)
		if err == nil {
			s.fireWorkflowEvent(ctx, "TASK_FAILED", map[string]string{"task_id": task.ID, "worker_id": req.WorkerID, "error": req.Message})
			s.notifySSE("task_failed")
		}
		return t, err
	}

	switch req.Signal {
	case protocol.SignalWorking:
		if task.State == protocol.TaskStateLeased || task.State == protocol.TaskStateNeedsInput {
			task, err = s.store.TransitionTask(ctx, task.ID, protocol.TaskStateRunning, req.WorkerID, req.Message)
			if err != nil {
				return nil, err
			}
		}
		_, _, _ = s.store.Heartbeat(ctx, req.WorkerID, task.ID, s.cfg.LeaseDuration)
		return task, nil

	case protocol.SignalNeedsInput:
		_ = s.store.AppendTranscript(ctx, task.ID, nonEmpty(req.Provider, req.WorkerID), "assistant", req.Message)
		t, err := s.store.TransitionTask(ctx, task.ID, protocol.TaskStateNeedsInput, req.WorkerID, req.Message)
		if err == nil {
			s.fireWorkflowEvent(ctx, "NEEDS_INPUT", map[string]string{"task_id": task.ID, "worker_id": req.WorkerID, "question": req.Message})
		}
		return t, err

	case protocol.SignalCooldown:
		until := time.Now().UTC().Add(5 * time.Minute)
		if req.RetryAfter != nil && !req.RetryAfter.IsZero() {
			until = req.RetryAfter.UTC()
		}
		_ = s.store.AppendTranscript(ctx, task.ID, nonEmpty(req.Provider, req.WorkerID), "system", "COOLDOWN/QUOTA: "+req.Message)
		requeued, err := s.store.SetWorkerCooldown(ctx, req.WorkerID, until, req.Message)
		if err != nil {
			return nil, err
		}
		if requeued != nil {
			// If checkpoint push failed during cooldown, escalate to NEEDS_INPUT instead of blindly re-queuing
			// onto another worker that would lack the unpushed local commits.
			if req.CheckpointError != "" {
				escMsg := fmt.Sprintf("Worker %s hit cooldown (%s), but checkpoint push failed (%s); refusing silent failover to prevent work loss.",
					req.WorkerID, req.Message, req.CheckpointError)
				t, terr := s.store.TransitionTask(ctx, requeued.ID, protocol.TaskStateNeedsInput, req.WorkerID, escMsg)
				if terr == nil {
					s.fireWorkflowEvent(ctx, "NEEDS_INPUT", map[string]string{"task_id": requeued.ID, "worker_id": req.WorkerID, "question": escMsg})
					s.notifySSE("checkpoint_failed")
					return t, nil
				}
			}
			// Engine fallback: shift required_tags to next fallback engine if configured.
			failedCLI := req.Provider
			if failedCLI == "" {
				if wkr, werr := s.store.GetWorker(ctx, req.WorkerID); werr == nil && len(wkr.SupportedCLIs) > 0 {
					failedCLI = wkr.SupportedCLIs[0]
				}
			}
			rc, _ := s.store.GetRuntimeConfig(ctx)
			if shifted, nextTags, _ := s.store.AdvanceTaskFallback(ctx, requeued.ID, failedCLI, rc.FallbackOrder); shifted {
				s.log.Printf("task %s fell back from %s to tags %v", requeued.ID, failedCLI, nextTags)
				requeued, _ = s.store.GetTask(ctx, requeued.ID)
			}
			s.fireWorkflowEvent(ctx, "COOLDOWN_REQUEUE", map[string]string{"task_id": requeued.ID, "worker_id": req.WorkerID, "reason": req.Message})
			s.broadcastWS(protocol.WSTypeWake, map[string]string{"task_id": requeued.ID, "reason": "cooldown_fallback"})
			return requeued, nil
		}
		return s.store.GetTask(ctx, task.ID)

	case protocol.SignalSubmitted:
		if req.Message != "" && !task.ReadOnly {
			_ = s.store.AppendTranscript(ctx, task.ID, nonEmpty(req.Provider, req.WorkerID), "assistant", req.Message)
		}
		_ = s.store.ReleaseFiles(ctx, task.ID, nil)
		stage := task.ActiveStage()
		if stage != nil && (stage.Kind == protocol.StageAudit || stage.Kind == protocol.StagePlan) {
			return s.handleReadOnlyStageSubmission(ctx, task, req)
		}
		if stage != nil && stage.Kind == protocol.StageReview {
			return s.handleReviewSubmission(ctx, task, req)
		}
		// Implementation stage requires a verified commit SHA when a Git repo is attached (FR-11).
		if (task.Repo != "" || task.RepoURL != "") && task.LastCommitSHA == "" && req.CommitSHA == "" {
			return nil, errors.New("SUBMITTED signal for implement stage requires verified commit_sha")
		}
		return s.handleImplementSubmission(ctx, task, req)

	default:
		return nil, fmt.Errorf("unknown signal %q", req.Signal)
	}
}

func (s *Server) handleImplementSubmission(ctx context.Context, task *protocol.Task, req protocol.WorkerSignalRequest) (*protocol.Task, error) {
	// Clear rebase flag and invalidate any prior review approval now that a fresh commit was pushed.
	f := false
	emptySHA := ""
	pendingRev := "PENDING"
	implWorker := req.WorkerID
	task, _ = s.store.UpdateTaskFields(ctx, task.ID, store.TaskUpdate{
		NeedsRebase:           &f,
		ImplementedByWorkerID: &implWorker,
		ReviewedCommitSHA:     &emptySHA,
		ReviewStatus:          &pendingRev,
	})
	s.store.RecordWorkerOutcome(ctx, req.WorkerID, true)

	// Active file collision check against reservations and other in-flight tasks.
	if len(task.ChangedFiles) > 0 {
		if collisions, err := s.store.DetectFileCollisions(ctx); err == nil {
			for _, c := range collisions {
				if c.TaskA == task.ID || c.TaskB == task.ID {
					_ = s.store.AppendEvent(ctx, task.ID, "FILE_COLLISION", "collision-detector", c.Detail)
					s.fireWorkflowEvent(ctx, "FILE_COLLISION", map[string]string{
						"task_id": task.ID,
						"path":    c.Path,
						"detail":  c.Detail,
					})
				}
			}
		}
	}

	// Open or update GitHub PR with structured handoff summary (FR-13).
	if s.gh != nil && task.Repo != "" && task.Branch != "" {
		body := fmt.Sprintf("## Hydra Task `%s`\n\n**Worker:** `%s`\n**Commit:** `%s`\n\n### Summary\n%s\n\n### Tests Run\n%s\n",
			task.ID, req.WorkerID, task.LastCommitSHA, req.Message, nonEmpty(req.TestsRun, "Not reported"))
		pr, err := s.gh.CreateOrUpdatePR(ctx, task.Repo, task.Branch, task.BaseBranch, task.Title, body)
		if err != nil {
			s.log.Printf("create/update PR for %s failed: %v", task.ID, err)
		} else if pr != nil {
			ci := "pending"
			task, _ = s.store.UpdateTaskFields(ctx, task.ID, store.TaskUpdate{
				PRNumber: &pr.Number,
				PRURL:    &pr.HTMLURL,
				CIStatus: &ci,
			})
		}
		// Wait for GitHub Actions CI gate (FR-14).
		return s.store.TransitionTask(ctx, task.ID, protocol.TaskStateCIPending, req.WorkerID, "PR updated; awaiting CI")
	}

	// No GitHub client configured: advance pipeline directly.
	return s.advanceAfterCI(ctx, task, req.WorkerID)
}

func (s *Server) handleReadOnlyStageSubmission(ctx context.Context, task *protocol.Task, req protocol.WorkerSignalRequest) (*protocol.Task, error) {
	revWorker := req.WorkerID
	prov := req.Provider
	if prov == "" {
		if wkr, err := s.store.GetWorker(ctx, req.WorkerID); err == nil {
			prov = workerProvider(*wkr)
		}
	}
	method := nonEmpty(req.ReviewMethod, task.ReviewMethod)
	if method == "" {
		method = string(protocol.ReviewMethodFreshThread)
	}
	upd := store.TaskUpdate{
		ReviewedByWorkerID: &revWorker,
		ReviewProvider:     &prov,
		ReviewMethod:       &method,
	}
	if req.Model != "" {
		upd.ReviewModel = &req.Model
	}
	if req.ThreadID != "" {
		upd.ReviewThreadID = &req.ThreadID
	}
	if req.ChildID != "" {
		upd.ReviewChildID = &req.ChildID
	}
	if req.StructuredOutput != "" {
		upd.StructuredOutput = &req.StructuredOutput
	}
	if task.PinnedSHA != "" {
		sha := task.PinnedSHA
		upd.ReviewedCommitSHA = &sha
	}
	task, _ = s.store.UpdateTaskFields(ctx, task.ID, upd)
	s.store.RecordWorkerOutcome(ctx, req.WorkerID, true)
	return s.store.TransitionTask(ctx, task.ID, protocol.TaskStateApproved, req.WorkerID, "read-only stage completed")
}

func (s *Server) handleReviewSubmission(ctx context.Context, task *protocol.Task, req protocol.WorkerSignalRequest) (*protocol.Task, error) {
	rev := req.Review
	if rev == nil || (rev.Verdict != protocol.VerdictApproved && rev.Verdict != protocol.VerdictChangesRequested) {
		return nil, errors.New("review submission requires an explicit structured verdict (APPROVED or CHANGES_REQUESTED)")
	}

	// Post structured review comment to PR (FR-16, FR-19).
	if s.gh != nil && task.Repo != "" && task.PRNumber > 0 {
		var sb strings.Builder
		fmt.Fprintf(&sb, "## Hydra Review (%s) — **%s**\n\n%s\n", req.WorkerID, rev.Verdict, rev.Summary)
		for _, c := range rev.Comments {
			if c.File != "" {
				fmt.Fprintf(&sb, "- `%s:%d`: %s\n", c.File, c.Line, c.Comment)
			} else {
				fmt.Fprintf(&sb, "- %s\n", c.Comment)
			}
		}
		_ = s.gh.PostPRComment(ctx, task.Repo, task.PRNumber, sb.String())
	}

	rounds := task.ReviewRounds + 1
	revWorker := req.WorkerID
	revStatus := string(rev.Verdict)
	revProv := req.Provider
	if revProv == "" {
		if wkr, err := s.store.GetWorker(ctx, req.WorkerID); err == nil {
			revProv = workerProvider(*wkr)
		}
	}
	implProv := ""
	if task.ImplementedByWorkerID != "" {
		if iw, err := s.store.GetWorker(ctx, task.ImplementedByWorkerID); err == nil {
			implProv = workerProvider(*iw)
		}
	}
	// Never label a same-provider review as cross-provider.
	crossProv := implProv != "" && revProv != "" && !strings.EqualFold(implProv, revProv)
	revMethod := nonEmpty(req.ReviewMethod, task.ReviewMethod)
	if revMethod == "" {
		if task.ImplementedByWorkerID != "" && task.ImplementedByWorkerID != req.WorkerID {
			revMethod = string(protocol.ReviewMethodDistinctWorker)
		} else {
			revMethod = string(protocol.ReviewMethodFreshThread)
		}
	}

	upd := store.TaskUpdate{
		ReviewedByWorkerID:  &revWorker,
		ReviewStatus:        &revStatus,
		ReviewRounds:        &rounds,
		ReviewProvider:      &revProv,
		ReviewMethod:        &revMethod,
		ReviewCrossProvider: &crossProv,
	}
	if req.Model != "" {
		upd.ReviewModel = &req.Model
	}
	if req.ThreadID != "" {
		upd.ReviewThreadID = &req.ThreadID
	}
	if req.ChildID != "" {
		upd.ReviewChildID = &req.ChildID
	}
	if rev.Verdict == protocol.VerdictApproved {
		sha := task.LastCommitSHA
		upd.ReviewedCommitSHA = &sha
	}
	task, _ = s.store.UpdateTaskFields(ctx, task.ID, upd)
	s.store.RecordWorkerOutcome(ctx, req.WorkerID, true)

	if rev.Verdict == protocol.VerdictApproved {
		s.notifySSE("review_approved")
		return s.advancePastReview(ctx, task, req.WorkerID)
	}

	// CHANGES_REQUESTED: route structured feedback back to implement stage (FR-19).
	var fb strings.Builder
	fmt.Fprintf(&fb, "Reviewer (%s) requested changes:\n%s\n", req.WorkerID, rev.Summary)
	for _, c := range rev.Comments {
		if c.File != "" {
			fmt.Fprintf(&fb, "- %s:%d: %s\n", c.File, c.Line, c.Comment)
		} else {
			fmt.Fprintf(&fb, "- %s\n", c.Comment)
		}
	}
	_ = s.store.AppendEvent(ctx, task.ID, "REVIEW_CHANGES_REQUESTED", req.WorkerID, fb.String())
	_ = s.store.AppendTranscript(ctx, task.ID, nonEmpty(req.Provider, req.WorkerID), "steer", fb.String())

	// Bounded review cycles: escalate to NEEDS_INPUT (Intervention Inbox) when max_review_rounds is reached.
	if task.MaxReviewRounds > 0 && rounds >= task.MaxReviewRounds {
		escMsg := fmt.Sprintf("Review round limit reached (%d/%d). Last reviewer feedback:\n%s", rounds, task.MaxReviewRounds, fb.String())
		t, err := s.store.TransitionTask(ctx, task.ID, protocol.TaskStateNeedsInput, req.WorkerID, escMsg)
		if err == nil {
			s.fireWorkflowEvent(ctx, "NEEDS_INPUT", map[string]string{"task_id": task.ID, "worker_id": req.WorkerID, "question": escMsg})
			s.notifySSE("needs_input")
		}
		return t, err
	}

	// Reset stage back to first implement stage and clear cross-provider session_id.
	implIdx := 0
	for i, st := range task.Pipeline {
		if st.Kind == protocol.StageImplement {
			implIdx = i
			break
		}
	}
	emptySID := ""
	emptyAllowed := ""
	readOnlyFalse := false
	task, err := s.store.UpdateTaskFields(ctx, task.ID, store.TaskUpdate{
		CurrentStage:      &implIdx,
		SessionID:         &emptySID,
		AllowedReviewerID: &emptyAllowed,
		ReadOnly:          &readOnlyFalse,
	})
	if err != nil {
		return nil, err
	}
	_, _ = s.store.EnqueueSteer(ctx, task.ID, "", req.WorkerID, fb.String())
	// Release reviewer and set state to QUEUED so an implementer claims it.
	task, err = s.store.TransitionTask(ctx, task.ID, protocol.TaskStateQueued, req.WorkerID, "review requested changes")
	if err != nil {
		return nil, err
	}
	return task, nil
}

func (s *Server) advanceAfterCI(ctx context.Context, task *protocol.Task, actor string) (*protocol.Task, error) {
	nextStage := task.CurrentStage + 1
	emptySID := ""
	if nextStage < len(task.Pipeline) {
		st := task.Pipeline[nextStage]
		switch st.Kind {
		case protocol.StageReview:
			// Clear machine/provider-local session_id when handing off from implement -> review.
			// Pin exact commit SHA and enforce read-only isolation for the review stage.
			ro := true
			emptyAllowed := ""
			emptyMethod := ""
			pinned := task.LastCommitSHA
			task, err := s.store.UpdateTaskFields(ctx, task.ID, store.TaskUpdate{
				CurrentStage:      &nextStage,
				SessionID:         &emptySID,
				ReadOnly:          &ro,
				PinnedSHA:         &pinned,
				AllowedReviewerID: &emptyAllowed,
				ReviewMethod:      &emptyMethod,
			})
			if err != nil {
				return nil, err
			}
			t, err := s.store.TransitionTask(ctx, task.ID, protocol.TaskStateReview, actor, "CI green; advancing to review")
			if err == nil && (t.ReviewPolicy != "" || t.ObjectiveID != "") {
				s.reconcileReviewAssignments(ctx)
			}
			return t, err
		case protocol.StageMerge:
			task, err := s.store.UpdateTaskFields(ctx, task.ID, store.TaskUpdate{CurrentStage: &nextStage, SessionID: &emptySID})
			if err != nil {
				return nil, err
			}
			task, err = s.store.TransitionTask(ctx, task.ID, protocol.TaskStateApproved, actor, "CI green; ready to merge")
			if err != nil {
				return nil, err
			}
			return s.performMerge(ctx, task, "squash", false)
		}
	}
	return s.store.TransitionTask(ctx, task.ID, protocol.TaskStateApproved, actor, "CI green; ready for approval/merge")
}

func (s *Server) advancePastReview(ctx context.Context, task *protocol.Task, actor string) (*protocol.Task, error) {
	nextStage := task.CurrentStage + 1
	emptySID := ""
	if nextStage < len(task.Pipeline) && task.Pipeline[nextStage].Kind == protocol.StageMerge {
		task, err := s.store.UpdateTaskFields(ctx, task.ID, store.TaskUpdate{CurrentStage: &nextStage, SessionID: &emptySID})
		if err != nil {
			return nil, err
		}
		task, err = s.store.TransitionTask(ctx, task.ID, protocol.TaskStateApproved, actor, "review approved; auto-merging")
		if err != nil {
			return nil, err
		}
		return s.performMerge(ctx, task, "squash", false)
	}
	return s.store.TransitionTask(ctx, task.ID, protocol.TaskStateApproved, actor, "review approved")
}

// --- Steering, Cancel, Merge, Handoff ---

func (s *Server) handleSteerTask(w http.ResponseWriter, r *http.Request, taskID string) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	var req protocol.SteerTaskRequest
	if err := readJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if strings.TrimSpace(req.Message) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "message is required"})
		return
	}
	if req.Sender == "" {
		req.Sender = "commander"
	}

	task, err := s.store.GetTask(r.Context(), taskID)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	if task.State.IsTerminal() {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "cannot steer terminal task"})
		return
	}

	sm, err := s.store.EnqueueSteer(r.Context(), task.ID, task.AssignedWorkerID, req.Sender, req.Message)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	_ = s.store.AppendTranscript(r.Context(), task.ID, req.Sender, "steer", req.Message)

	if task.State == protocol.TaskStateNeedsInput {
		_, _ = s.store.TransitionTask(r.Context(), task.ID, protocol.TaskStateRunning, req.Sender, "input provided via steer")
	}

	// Push immediately over WebSocket if target worker is connected (NFR-02: <3s steering latency).
	pushed := false
	if task.AssignedWorkerID != "" {
		if s.pushToWorker(task.AssignedWorkerID, protocol.WSTypeSteer, sm) {
			_ = s.store.MarkSteerDelivered(r.Context(), sm.ID)
			pushed = true
		}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"steer":          sm,
		"pushed_live_ws": pushed,
	})
}

func (s *Server) handleAckSteer(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	var req protocol.AckSteerRequest
	if err := readJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := s.store.AckSteer(r.Context(), req.SteerID, req.WorkerID); err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handleCancelTask(w http.ResponseWriter, r *http.Request, taskID string) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	task, err := s.store.GetTask(r.Context(), taskID)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	assigned := task.AssignedWorkerID
	_ = s.store.ReleaseFiles(r.Context(), taskID, nil)
	updated, err := s.store.TransitionTask(r.Context(), taskID, protocol.TaskStateCancelled, "commander", "cancelled by commander")
	if err != nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}
	if assigned != "" {
		s.pushToWorker(assigned, protocol.WSTypeCancel, map[string]string{"task_id": taskID})
	}
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handleApproveMerge(w http.ResponseWriter, r *http.Request, taskID string) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	var req protocol.ApproveMergeRequest
	_ = readJSON(r, &req)

	task, err := s.store.GetTask(r.Context(), taskID)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	merged, err := s.performMerge(r.Context(), task, req.MergeMethod, req.Force)
	if err != nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, merged)
}

func (s *Server) performMerge(ctx context.Context, task *protocol.Task, method string, force bool) (*protocol.Task, error) {
	// Strict review guarantee: if the pipeline includes a review stage, require APPROVED review bound to the exact current commit SHA.
	if !force {
		hasReviewStage := false
		for _, st := range task.Pipeline {
			if st.Kind == protocol.StageReview {
				hasReviewStage = true
				break
			}
		}
		if hasReviewStage {
			if task.ReviewStatus != string(protocol.VerdictApproved) {
				return nil, fmt.Errorf("cannot merge: review stage has not been APPROVED (status=%q)", task.ReviewStatus)
			}
			if task.LastCommitSHA != "" && task.ReviewedCommitSHA != task.LastCommitSHA {
				return nil, fmt.Errorf("cannot merge: review approval is stale (reviewed SHA %q != current HEAD %q)", task.ReviewedCommitSHA, task.LastCommitSHA)
			}
		}
	}

	if !force {
		if s.gh == nil {
			return nil, errors.New("cannot merge: GitHub client is not configured (use force=true to mark merged without GitHub)")
		}
		if task.Repo == "" {
			return nil, errors.New("cannot merge: task has no GitHub repository configured")
		}
		if task.PRNumber <= 0 {
			return nil, errors.New("cannot merge: task has no Pull Request to merge")
		}
	}

	if s.gh != nil && task.Repo != "" && task.PRNumber > 0 {
		// Verify CI is strictly green unless forced (FR-14); fail closed on missing CI or lookup error.
		if !force && task.LastCommitSHA != "" {
			ci, err := s.gh.GetCIStatus(ctx, task.Repo, task.LastCommitSHA)
			if err != nil {
				return nil, fmt.Errorf("cannot merge: failed to verify CI status: %w", err)
			}
			if ci == nil || ci.State != "success" {
				st := "unknown"
				sum := ""
				if ci != nil {
					st = ci.State
					sum = ci.Summary
				}
				return nil, fmt.Errorf("cannot merge: CI status is %s (%s); passing CI checks are required", st, sum)
			}
		}
		// Check for merge conflicts / stale base (FR-15) AND verify exact commit SHA before merge; fail closed on lookup error.
		pr, err := s.gh.GetPR(ctx, task.Repo, task.PRNumber)
		if err != nil {
			if !force {
				return nil, fmt.Errorf("cannot merge: failed to fetch PR #%d: %w", task.PRNumber, err)
			}
		} else if pr != nil {
			if !force && task.LastCommitSHA != "" && pr.HeadSHA != "" && pr.HeadSHA != task.LastCommitSHA {
				return nil, fmt.Errorf("exact commit SHA mismatch before merge: PR #%d head is %s, expected verified commit %s", task.PRNumber, pr.HeadSHA, task.LastCommitSHA)
			}
			if pr.MergeableState == "dirty" || (pr.Mergeable != nil && !*pr.Mergeable) {
				t := true
				_, _ = s.store.UpdateTaskFields(ctx, task.ID, store.TaskUpdate{NeedsRebase: &t})
				_, _ = s.store.EnqueueSteer(ctx, task.ID, "", "hub",
					fmt.Sprintf("Base branch %q has advanced with merge conflicts. Please rebase branch %q onto origin/%s, resolve conflicts, and push.", task.BaseBranch, task.Branch, task.BaseBranch))
				_, _ = s.store.TransitionTask(ctx, task.ID, protocol.TaskStateQueued, "hub", "merge conflict detected; routing rebase turn")
				return nil, errors.New("PR has merge conflicts; routed rebase turn back to worker queue")
			}
		}
		var mergeSHA string
		if vm, ok := s.gh.(github.VerifiedMerger); ok {
			expectedSHA := task.LastCommitSHA
			if force {
				expectedSHA = ""
			}
			mergeSHA, err = vm.MergePRWithSHA(ctx, task.Repo, task.PRNumber, method, expectedSHA)
			if err != nil {
				return nil, fmt.Errorf("github verified merge PR #%d: %w", task.PRNumber, err)
			}
		} else {
			if err := s.gh.MergePR(ctx, task.Repo, task.PRNumber, method); err != nil {
				return nil, fmt.Errorf("github merge PR #%d: %w", task.PRNumber, err)
			}
		}
		_ = s.store.UpdateTaskMergeAndDeployment(ctx, task.ID, mergeSHA, "pending")
	}

	_ = s.store.ReleaseFiles(ctx, task.ID, nil)
	if task.State != protocol.TaskStateApproved && protocol.ValidTransition(task.State, protocol.TaskStateApproved) {
		var err error
		task, err = s.store.TransitionTask(ctx, task.ID, protocol.TaskStateApproved, "commander", "approved for merge")
		if err != nil {
			return nil, err
		}
	}
	return s.store.TransitionTask(ctx, task.ID, protocol.TaskStateMerged, "commander", "PR merged")
}

func (s *Server) handleHandoffNote(w http.ResponseWriter, r *http.Request, taskID string) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	var req protocol.HandoffNoteRequest
	if err := readJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	task, err := s.store.GetTask(r.Context(), taskID)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	_ = s.store.AppendEvent(r.Context(), task.ID, "HANDOFF_NOTE", req.Author, req.Note)
	if s.gh != nil && task.Repo != "" {
		if task.PRNumber > 0 {
			_ = s.gh.PostPRComment(r.Context(), task.Repo, task.PRNumber, fmt.Sprintf("**Handoff (%s):**\n\n%s", req.Author, req.Note))
		}
		// Also persist to orphan branch refs/heads/agent-state (FR-16, NFR-05).
		_ = s.gh.WriteAgentState(r.Context(), task.Repo, fmt.Sprintf("tasks/%s/handoff.md", task.ID), req.Note, "hydra: handoff note for "+task.ID)
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

// handleGitHubWebhook accepts check_run / check_suite events for instant CI updates (FR-14).
func (s *Server) handleGitHubWebhook(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 2<<20))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if s.cfg.WebhookSecret != "" {
		sig := strings.TrimPrefix(r.Header.Get("X-Hub-Signature-256"), "sha256=")
		mac := hmac.New(sha256.New, []byte(s.cfg.WebhookSecret))
		mac.Write(body)
		expected := hex.EncodeToString(mac.Sum(nil))
		if subtle.ConstantTimeCompare([]byte(sig), []byte(expected)) != 1 {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid webhook signature"})
			return
		}
	}
	// Autonomous GitHub Issue intake on `issues` webhook events.
	if strings.EqualFold(r.Header.Get("X-GitHub-Event"), "issues") {
		var payload struct {
			Action     string `json:"action"`
			Repository struct {
				FullName string `json:"full_name"`
			} `json:"repository"`
			Issue struct {
				Number int    `json:"number"`
				Title  string `json:"title"`
				Body   string `json:"body"`
				Labels []struct {
					Name string `json:"name"`
				} `json:"labels"`
			} `json:"issue"`
		}
		if json.Unmarshal(body, &payload) == nil && (payload.Action == "opened" || payload.Action == "labeled") {
			rc, _ := s.store.GetRuntimeConfig(r.Context())
			wantLabel := strings.ToLower(nonEmpty(rc.IssueIntakeLabel, "hydra"))
			matched := false
			var labelNames []string
			for _, lb := range payload.Issue.Labels {
				labelNames = append(labelNames, lb.Name)
				if strings.EqualFold(lb.Name, wantLabel) {
					matched = true
				}
			}
			if matched {
				_, _ = s.intakeIssue(r.Context(), protocol.IssueIntakeRequest{
					Number: payload.Issue.Number,
					Title:  payload.Issue.Title,
					Body:   payload.Issue.Body,
					Labels: labelNames,
					Repo:   payload.Repository.FullName,
				})
			}
		}
	}
	// Trigger an immediate CI & deployment poll pass asynchronously.
	go func() {
		s.PollCIOnce(context.Background())
		s.monitorDeployments(context.Background())
	}()
	writeJSON(w, http.StatusAccepted, map[string]bool{"ok": true})
}

func nonEmpty(v, fallback string) string {
	if strings.TrimSpace(v) == "" {
		return fallback
	}
	return v
}
