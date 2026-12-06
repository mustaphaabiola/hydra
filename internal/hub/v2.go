package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/mustaphaabiola/hydra/internal/github"
	"github.com/mustaphaabiola/hydra/internal/protocol"
	"github.com/mustaphaabiola/hydra/internal/store"
	"github.com/mustaphaabiola/hydra/internal/vibe"
)

func (s *Server) registerV2Routes(mux *http.ServeMux) {
	mux.HandleFunc("/", s.handleDashboard)
	mux.Handle("/api/v1/vibe/snapshot", s.requireAuth(http.HandlerFunc(s.handleVibeSnapshot)))
	mux.Handle("/api/v1/vibe/agents.md", s.requireAuth(http.HandlerFunc(s.handleVibeAgentsMD)))
	mux.Handle("/api/v1/vibe/reservations", s.requireAuth(http.HandlerFunc(s.handleFileReservations)))
	mux.Handle("/api/v1/vibe/messages", s.requireAuth(http.HandlerFunc(s.handlePeerMessages)))
	mux.Handle("/api/v1/vibe/messages/", s.requireAuth(http.HandlerFunc(s.handlePeerMessageAck)))
	mux.Handle("/api/v1/vibe/knowledge", s.requireAuth(http.HandlerFunc(s.handleKnowledge)))
	mux.Handle("/api/v1/worker-events", s.requireAuth(http.HandlerFunc(s.handleWorkerEvents)))
	mux.Handle("/api/v1/integrations", s.requireAuth(http.HandlerFunc(s.handleIntegrateTasks)))
	mux.Handle("/api/v1/intake/issue", s.requireAuth(http.HandlerFunc(s.handleIssueIntake)))
	mux.Handle("/api/v1/workflows", s.requireAuth(http.HandlerFunc(s.handleWorkflows)))
	mux.Handle("/api/v1/workflows/", s.requireAuth(http.HandlerFunc(s.handleWorkflowDelete)))
	s.registerV3Routes(mux)
}

func (s *Server) buildVibeSnapshot(ctx context.Context) vibe.Snapshot {
	rc, _ := s.store.GetRuntimeConfig(ctx)
	if rc.Repo == "" {
		rc.Repo = s.cfg.DefaultRepo
	}
	workers, _ := s.store.ListWorkers(ctx)
	tasks, _ := s.store.ListTasks(ctx)
	res, _ := s.store.ListFileReservations(ctx)
	cols, _ := s.store.DetectFileCollisions(ctx)
	msgs, _ := s.store.ListPeerMessages(ctx, "", false, 30)
	know, _ := s.store.ListKnowledge(ctx)
	events, _ := s.store.ListWorkerEvents(ctx, "", 50)
	inbox := s.buildInterventionInbox(ctx)
	return vibe.Snapshot{
		GeneratedAt:  time.Now().UTC(),
		Config:       rc,
		Workers:      workers,
		Tasks:        tasks,
		Reservations: res,
		Collisions:   cols,
		Messages:     msgs,
		Knowledge:    know,
		WorkerEvents: events,
		Inbox:        inbox,
	}
}

func (s *Server) handleVibeSnapshot(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	writeJSON(w, http.StatusOK, s.buildVibeSnapshot(r.Context()))
}

func (s *Server) handleVibeAgentsMD(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	w.Header().Set("Content-Type", "text/markdown; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(vibe.RenderMinifiedAgentsMD(s.buildVibeSnapshot(r.Context()))))
}

func (s *Server) handleFileReservations(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		res, err := s.store.ListFileReservations(r.Context())
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"reservations": res})
	case http.MethodPost:
		var req protocol.ReserveFilesRequest
		if err := readJSON(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		res, err := s.store.ReserveFiles(r.Context(), req)
		if err != nil {
			status := http.StatusBadRequest
			if errors.Is(err, store.ErrFileReserved) {
				status = http.StatusConflict
			}
			writeJSON(w, status, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"reservations": res})
	case http.MethodDelete:
		var req struct {
			TaskID string   `json:"task_id"`
			Paths  []string `json:"paths,omitempty"`
		}
		_ = readJSON(r, &req)
		if req.TaskID == "" {
			req.TaskID = r.URL.Query().Get("task_id")
		}
		if req.TaskID == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "task_id is required"})
			return
		}
		if err := s.store.ReleaseFiles(r.Context(), req.TaskID, req.Paths); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
	}
}

func (s *Server) handlePeerMessages(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		to := r.URL.Query().Get("to")
		topic := r.URL.Query().Get("topic")
		unconsumed := r.URL.Query().Get("unconsumed") == "1" || r.URL.Query().Get("unconsumed") == "true"
		msgs, err := s.store.ListPeerMessagesFiltered(r.Context(), to, topic, unconsumed, 100)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"messages": msgs})
	case http.MethodPost:
		var req protocol.SendPeerMessageRequest
		if err := readJSON(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		// Assign message source server-side so MCP/API callers cannot masquerade as workers.
		if wid := strings.TrimSpace(r.Header.Get("X-Hydra-Worker-ID")); wid != "" {
			req.Source = "worker"
			if strings.TrimSpace(req.From) == "" {
				req.From = wid
			}
		} else if strings.EqualFold(strings.TrimSpace(r.Header.Get("X-Hydra-Client")), "mcp") {
			req.Source = "mcp"
		} else {
			req.Source = "api"
		}
		msg, err := s.store.SendPeerMessage(r.Context(), req)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		woken := false
		if msg.To != "" && msg.To != "*" {
			s.pushToWorker(msg.To, protocol.WSTypeVibeMessage, msg)
			if req.Wake {
				woken = s.pushToWorker(msg.To, protocol.WSTypeWake, map[string]any{"reason": "peer_message", "message_id": msg.ID})
			}
		} else {
			s.broadcastWS(protocol.WSTypeVibeMessage, msg)
			if req.Wake {
				s.broadcastWS(protocol.WSTypeWake, map[string]any{"reason": "broadcast_message", "message_id": msg.ID})
				woken = true
			}
		}
		if req.Wake && woken {
			_ = s.store.SetPeerMessageWoken(r.Context(), msg.ID, true)
			msg.Woken = true
		}
		writeJSON(w, http.StatusCreated, map[string]any{"message": msg, "woken": woken})
	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
	}
}

func (s *Server) handlePeerMessageAck(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	rest := strings.TrimPrefix(r.URL.Path, "/api/v1/vibe/messages/")
	parts := strings.Split(strings.Trim(rest, "/"), "/")
	if len(parts) != 2 || parts[1] != "ack" {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown route"})
		return
	}
	id, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid message id"})
		return
	}
	var req protocol.AckPeerMessageRequest
	_ = readJSON(r, &req)
	if req.Consumer == "" {
		req.Consumer = "commander"
	}
	if err := s.store.AckPeerMessage(r.Context(), id, req.Consumer); err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, store.ErrNotFound) {
			status = http.StatusNotFound
		}
		writeJSON(w, status, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handleWorkerEvents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	workerID := r.URL.Query().Get("worker_id")
	limit := 50
	if raw := r.URL.Query().Get("limit"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			limit = n
		}
	}
	events, err := s.store.ListWorkerEvents(r.Context(), workerID, limit)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": events})
}

func (s *Server) handleKnowledge(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		q := r.URL.Query()
		entries, err := s.store.SearchKnowledge(r.Context(), q.Get("category"), q.Get("status"), q.Get("tag"), q.Get("q"))
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"knowledge": entries})
	case http.MethodPost:
		var req protocol.PutKnowledgeRequest
		if err := readJSON(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		entry, err := s.store.PutKnowledge(r.Context(), req)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, entry)
	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
	}
}

func (s *Server) handleTaskTranscript(w http.ResponseWriter, r *http.Request, taskID string) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	entries, err := s.store.ListTranscript(r.Context(), taskID)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"task_id": taskID, "transcript": entries})
}

// handleInterveneTask provides human-in-the-loop controls (answer NEEDS_INPUT, steer, reassign, approve, retry).
func (s *Server) handleInterveneTask(w http.ResponseWriter, r *http.Request, taskID string) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	var req protocol.InterveneTaskRequest
	if err := readJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	task, err := s.store.GetTask(r.Context(), taskID)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}

	switch strings.ToLower(strings.TrimSpace(req.Action)) {
	case "answer", "steer":
		if strings.TrimSpace(req.Message) == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "message is required"})
			return
		}
		sm, err := s.store.EnqueueSteer(r.Context(), task.ID, task.AssignedWorkerID, "human", req.Message)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		_ = s.store.AppendTranscript(r.Context(), task.ID, "human", "steer", req.Message)
		if task.State == protocol.TaskStateNeedsInput {
			_, _ = s.store.TransitionTask(r.Context(), task.ID, protocol.TaskStateRunning, "human", "human answered NEEDS_INPUT")
		}
		if task.AssignedWorkerID != "" {
			if s.pushToWorker(task.AssignedWorkerID, protocol.WSTypeSteer, sm) {
				_ = s.store.MarkSteerDelivered(r.Context(), sm.ID)
			}
			s.pushToWorker(task.AssignedWorkerID, protocol.WSTypeWake, map[string]string{"task_id": task.ID})
		}
		updated, _ := s.store.GetTask(r.Context(), task.ID)
		writeJSON(w, http.StatusOK, updated)

	case "reassign", "retry":
		updated, err := s.store.ReassignTask(r.Context(), task.ID, req.ReassignTags, req.Model)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		if req.Message != "" {
			_, _ = s.store.EnqueueSteer(r.Context(), task.ID, "", "human", req.Message)
			_ = s.store.AppendTranscript(r.Context(), task.ID, "human", "steer", req.Message)
		}
		s.broadcastWS(protocol.WSTypeWake, map[string]string{"task_id": task.ID, "reason": "human_reassign"})
		writeJSON(w, http.StatusOK, updated)

	case "approve":
		merged, err := s.performMerge(r.Context(), task, "squash", false)
		if err != nil {
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, merged)

	default:
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "action must be one of: answer, steer, reassign, retry, approve"})
	}
}

// handleIntegrateTasks combines multiple parallel implementation branches into a single integration task with tests.
func (s *Server) handleIntegrateTasks(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	var req protocol.IntegrateTasksRequest
	if err := readJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if len(req.TaskIDs) < 2 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "at least 2 task_ids are required to integrate"})
		return
	}

	var branches []string
	var repo, repoURL, baseBranch string
	for _, id := range req.TaskIDs {
		t, err := s.store.GetTask(r.Context(), id)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("unknown task %s: %v", id, err)})
			return
		}
		if t.Branch != "" {
			branches = append(branches, fmt.Sprintf("%s (branch=%s sha=%s)", t.ID, t.Branch, t.LastCommitSHA))
		} else {
			branches = append(branches, fmt.Sprintf("%s (state=%s)", t.ID, t.State))
		}
		if repo == "" && t.Repo != "" {
			repo = t.Repo
			repoURL = t.RepoURL
		}
		if baseBranch == "" && t.BaseBranch != "" {
			baseBranch = t.BaseBranch
		}
	}
	if req.BaseBranch != "" {
		baseBranch = req.BaseBranch
	}
	title := strings.TrimSpace(req.Title)
	if title == "" {
		title = "Integrate parallel tasks: " + strings.Join(req.TaskIDs, ", ")
	}
	testCmd := strings.TrimSpace(req.TestCommand)
	if testCmd == "" {
		testCmd = "the full project test suite"
	}
	prompt := fmt.Sprintf(
		"Combine and integrate the following parallel implementations onto your workspace branch:\n- %s\n\n"+
			"Steps:\n1. Fetch origin and merge each task branch cleanly, resolving any conflicts without losing functionality.\n"+
			"2. Run integrated tests (%s) and verify every check passes.\n"+
			"3. Commit and push the integrated result so Hydra can verify the exact HEAD commit SHA before merging.",
		strings.Join(branches, "\n- "), testCmd,
	)

	dreq := protocol.DispatchTaskRequest{
		Title:         title,
		Prompt:        prompt,
		RequiredTags:  req.RequiredTags,
		BaseBranch:    baseBranch,
		Repo:          repo,
		RepoURL:       repoURL,
		IntegrationOf: req.TaskIDs,
		VerifyCommand: strings.TrimSpace(req.TestCommand),
	}
	s.applyRepoDefaults(r.Context(), &dreq.Repo, &dreq.RepoURL, &dreq.BaseBranch)
	s.applyDefaultTags(r.Context(), &dreq.RequiredTags, dreq.Pipeline)

	task, err := s.store.CreateTask(r.Context(), dreq)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	s.broadcastWS(protocol.WSTypeWake, map[string]string{"task_id": task.ID, "reason": "integration_task"})
	writeJSON(w, http.StatusCreated, task)
}

// handleIssueIntake converts a GitHub Issue (from webhook or API) into an orchestrated Hydra task.
func (s *Server) handleIssueIntake(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	var req protocol.IssueIntakeRequest
	if err := readJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	task, err := s.intakeIssue(r.Context(), req)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusCreated, task)
}

func (s *Server) intakeIssue(ctx context.Context, req protocol.IssueIntakeRequest) (*protocol.Task, error) {
	if strings.TrimSpace(req.Title) == "" {
		return nil, errors.New("issue title is required")
	}
	prompt := fmt.Sprintf("Resolve GitHub Issue #%d: %s\n\n%s", req.Number, req.Title, strings.TrimSpace(req.Body))
	dreq := protocol.DispatchTaskRequest{
		Title:        fmt.Sprintf("#%d: %s", req.Number, req.Title),
		Prompt:       prompt,
		RequiredTags: req.RequiredTags,
		Repo:         req.Repo,
		SourceIssue:  req.Number,
	}
	s.applyRepoDefaults(ctx, &dreq.Repo, &dreq.RepoURL, &dreq.BaseBranch)
	s.applyDefaultTags(ctx, &dreq.RequiredTags, dreq.Pipeline)
	task, err := s.store.CreateTask(ctx, dreq)
	if err != nil {
		return nil, err
	}
	s.fireWorkflowEvent(ctx, "ISSUE_OPENED", map[string]string{
		"task_id": task.ID,
		"title":   task.Title,
		"issue":   strconv.Itoa(req.Number),
	})
	s.broadcastWS(protocol.WSTypeWake, map[string]string{"task_id": task.ID, "reason": "issue_intake"})
	return task, nil
}

func (s *Server) handleWorkflows(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		rules, err := s.store.ListWorkflowRules(r.Context(), r.URL.Query().Get("event_type"))
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"workflows": rules})
	case http.MethodPost:
		var rule protocol.WorkflowRule
		if err := readJSON(r, &rule); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		created, err := s.store.CreateWorkflowRule(r.Context(), rule)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusCreated, created)
	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
	}
}

func (s *Server) handleWorkflowDelete(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	idStr := strings.Trim(strings.TrimPrefix(r.URL.Path, "/api/v1/workflows/"), "/")
	id, err := strconv.ParseInt(idStr, 10, 64)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid workflow id"})
		return
	}
	if err := s.store.DeleteWorkflowRule(r.Context(), id); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) broadcastWS(msgType protocol.WSMessageType, payload any) {
	b, _ := json.Marshal(payload)
	s.wsMu.RLock()
	conns := make([]*wsConn, 0, len(s.conns))
	for _, c := range s.conns {
		conns = append(conns, c)
	}
	s.wsMu.RUnlock()
	for _, c := range conns {
		_ = c.send(protocol.WSEnvelope{Type: msgType, Payload: b})
	}
}

// fireWorkflowEvent executes any registered event-driven workflow rules matching eventType.
func (s *Server) fireWorkflowEvent(ctx context.Context, eventType string, vars map[string]string) {
	rules, err := s.store.ListWorkflowRules(ctx, eventType)
	if err != nil || len(rules) == 0 {
		return
	}
	render := func(tpl string) string {
		out := tpl
		for k, v := range vars {
			out = strings.ReplaceAll(out, "{{"+k+"}}", v)
		}
		return out
	}
	for _, rule := range rules {
		switch rule.Action {
		case "send_message":
			body := render(nonEmpty(rule.PromptTemplate, "Event "+eventType+" triggered"))
			msg, err := s.store.SendPeerMessage(ctx, protocol.SendPeerMessageRequest{
				From:  "workflow:" + rule.Name,
				To:    nonEmpty(rule.TargetWorker, "*"),
				Topic: strings.ToLower(eventType),
				Body:  body,
				Wake:  true,
			})
			if err == nil && msg.To != "*" {
				s.pushToWorker(msg.To, protocol.WSTypeVibeMessage, msg)
				s.pushToWorker(msg.To, protocol.WSTypeWake, map[string]any{"event": eventType})
			}
		case "wake":
			if rule.TargetWorker != "" {
				s.pushToWorker(rule.TargetWorker, protocol.WSTypeWake, map[string]any{"event": eventType, "vars": vars})
			} else {
				s.broadcastWS(protocol.WSTypeWake, map[string]any{"event": eventType, "vars": vars})
			}
		case "dispatch_task":
			prompt := render(nonEmpty(rule.PromptTemplate, "Handle event "+eventType))
			dreq := protocol.DispatchTaskRequest{
				Title:        fmt.Sprintf("[%s] %s", eventType, rule.Name),
				Prompt:       prompt,
				RequiredTags: rule.TargetTags,
			}
			s.applyRepoDefaults(ctx, &dreq.Repo, &dreq.RepoURL, &dreq.BaseBranch)
			_, _ = s.store.CreateTask(ctx, dreq)
		}
	}
}

// monitorDeployments checks GitHub deployment health for recently merged tasks.
func (s *Server) monitorDeployments(ctx context.Context) {
	dm, ok := s.gh.(github.DeploymentMonitor)
	if !ok || s.gh == nil {
		return
	}
	tasks, err := s.store.ListTasks(ctx)
	if err != nil {
		return
	}
	for _, t := range tasks {
		if t.State != protocol.TaskStateMerged || t.Repo == "" {
			continue
		}
		// Only terminal deployment states stop polling; "none" is non-terminal because GitHub may
		// create the deployment asynchronously after merge (stop after 15m if still never created).
		if t.DeploymentStatus == "success" || t.DeploymentStatus == "failure" || t.DeploymentStatus == "error" {
			continue
		}
		if t.DeploymentStatus == "none" && time.Since(t.UpdatedAt) > 15*time.Minute {
			continue
		}
		sha := t.MergeCommitSHA
		if sha == "" {
			sha = t.LastCommitSHA
		}
		if sha == "" {
			continue
		}
		res, err := dm.GetDeploymentStatus(ctx, t.Repo, sha)
		if err != nil || res == nil {
			continue
		}
		if res.State != "" && res.State != t.DeploymentStatus {
			_ = s.store.UpdateTaskMergeAndDeployment(ctx, t.ID, "", res.State)
			if res.State == "success" {
				_ = s.store.AppendEvent(ctx, t.ID, "DEPLOYMENT_HEALTHY", "deploy-monitor", res.Environment+": "+res.Description)
				s.fireWorkflowEvent(ctx, "DEPLOYMENT_HEALTHY", map[string]string{"task_id": t.ID, "env": res.Environment, "sha": sha})
			} else if res.State == "failure" || res.State == "error" {
				_ = s.store.AppendEvent(ctx, t.ID, "DEPLOYMENT_FAILED", "deploy-monitor", res.Environment+": "+res.Description)
				s.fireWorkflowEvent(ctx, "DEPLOYMENT_FAILED", map[string]string{"task_id": t.ID, "env": res.Environment, "sha": sha, "error": res.Description})
			}
		}
	}
}
