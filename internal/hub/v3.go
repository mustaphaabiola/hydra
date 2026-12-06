package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/mustaphaabiola/hydra/internal/protocol"
	"github.com/mustaphaabiola/hydra/internal/store"
)

func (s *Server) registerV3Routes(mux *http.ServeMux) {
	mux.Handle("/api/v1/vibe/collisions", s.requireAuth(http.HandlerFunc(s.handleFileCollisions)))
	mux.Handle("/api/v1/vibe/knowledge/", s.requireAuth(http.HandlerFunc(s.handleKnowledgeDelete)))
	mux.Handle("/api/v1/routing/capacity", s.requireAuth(http.HandlerFunc(s.handleRoutingCapacity)))
	mux.Handle("/api/v1/routing/recommend", s.requireAuth(http.HandlerFunc(s.handleRoutingRecommend)))
	mux.Handle("/api/v1/inbox", s.requireAuth(http.HandlerFunc(s.handleInterventionInbox)))
	mux.Handle("/api/v1/events/stream", s.requireAuth(http.HandlerFunc(s.handleEventStream)))
}

// --- Priority 1: Task Checkpoints ---

func (s *Server) handleTaskCheckpoints(w http.ResponseWriter, r *http.Request, taskID string) {
	switch r.Method {
	case http.MethodGet:
		cps, err := s.store.ListCheckpoints(r.Context(), taskID)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"task_id": taskID, "checkpoints": cps})
	case http.MethodPost:
		var cp protocol.TaskCheckpoint
		if err := readJSON(r, &cp); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		cp.TaskID = taskID
		if cp.Reason == "" {
			cp.Reason = "manual"
		}
		created, err := s.store.RecordCheckpoint(r.Context(), cp)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		s.notifySSE("checkpoint_recorded")
		writeJSON(w, http.StatusCreated, created)
	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
	}
}

// --- Priority 3: Provider-Independent Conversation Handoffs ---

func (s *Server) buildHandoffPacket(ctx context.Context, task *protocol.Task, fromProvider, note string, toTags []string, toModel string) protocol.HandoffPacket {
	transcript, _ := s.store.ListTranscript(ctx, task.ID)
	checkpoints, _ := s.store.ListCheckpoints(ctx, task.ID)
	sha := task.LastCheckpointSHA
	if sha == "" {
		sha = task.LastCommitSHA
	}
	return protocol.HandoffPacket{
		TaskID:        task.ID,
		Title:         task.Title,
		FromProvider:  fromProvider,
		FromWorkerID:  task.AssignedWorkerID,
		ToTags:        toTags,
		ToModel:       toModel,
		Branch:        task.Branch,
		CheckpointSHA: sha,
		ChangedFiles:  task.ChangedFiles,
		Summary:       task.Summary,
		Note:          note,
		Transcript:    transcript,
		Checkpoints:   checkpoints,
		CreatedAt:     time.Now().UTC(),
	}
}

func (s *Server) handleProviderHandoff(w http.ResponseWriter, r *http.Request, taskID string) {
	task, err := s.store.GetTask(r.Context(), taskID)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, store.ErrNotFound) {
			status = http.StatusNotFound
		}
		writeJSON(w, status, map[string]string{"error": err.Error()})
		return
	}

	switch r.Method {
	case http.MethodGet:
		pkt := s.buildHandoffPacket(r.Context(), task, "", "", task.ActiveRequiredTags(), task.Model)
		writeJSON(w, http.StatusOK, pkt)

	case http.MethodPost:
		var req protocol.HandoffTaskRequest
		if err := readJSON(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if task.State.IsTerminal() {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "cannot hand off terminal task"})
			return
		}
		prevWorker := task.AssignedWorkerID
		if prevWorker != "" {
			s.pushToWorker(prevWorker, protocol.WSTypeCancel, map[string]string{"task_id": task.ID})
		}
		_ = s.store.ReleaseFiles(r.Context(), task.ID, nil)

		if req.Note != "" {
			_ = s.store.AppendTranscript(r.Context(), task.ID, nonEmpty(req.FromProvider, "handoff"), "system", "HANDOFF NOTE: "+req.Note)
			_, _ = s.store.EnqueueSteer(r.Context(), task.ID, "", "handoff", req.Note)
		}
		updated, err := s.store.ReassignTask(r.Context(), task.ID, req.TargetTags, req.TargetModel)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		_ = s.store.AppendEvent(r.Context(), task.ID, "PROVIDER_HANDOFF", nonEmpty(req.FromProvider, "commander"), fmt.Sprintf("handed off to tags=%v model=%q", req.TargetTags, req.TargetModel))
		pkt := s.buildHandoffPacket(r.Context(), updated, req.FromProvider, req.Note, req.TargetTags, req.TargetModel)
		pkt.FromWorkerID = prevWorker
		s.broadcastWS(protocol.WSTypeWake, map[string]string{"task_id": task.ID, "reason": "provider_handoff"})
		s.notifySSE("provider_handoff")
		writeJSON(w, http.StatusOK, map[string]any{
			"task":    updated,
			"handoff": pkt,
		})

	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
	}
}

// --- Priority 5: Active File Collision Detection ---

func (s *Server) handleFileCollisions(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	collisions, err := s.store.DetectFileCollisions(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"collisions": collisions})
}

// --- Priority 6: Knowledge / ADR Delete ---

func (s *Server) handleKnowledgeDelete(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	rawKey := strings.Trim(strings.TrimPrefix(r.URL.Path, "/api/v1/vibe/knowledge/"), "/")
	key, err := url.PathUnescape(rawKey)
	if err != nil || strings.TrimSpace(key) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "knowledge key is required"})
		return
	}
	if err := s.store.DeleteKnowledge(r.Context(), key); err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, store.ErrNotFound) {
			status = http.StatusNotFound
		}
		writeJSON(w, status, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

// --- Priority 7: Subscription Capacity, Token Telemetry & Intelligent Routing ---

func (s *Server) handleRoutingCapacity(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	rc, _ := s.store.GetRuntimeConfig(r.Context())
	workers, _ := s.store.ListWorkers(r.Context())

	var totalIn, totalOut int64
	var totalSpend float64
	onlineCount, busyCount, cooldownCount := 0, 0, 0
	for _, wkr := range workers {
		totalIn += wkr.InputTokens
		totalOut += wkr.OutputTokens
		totalSpend += wkr.SpentUSD
		switch wkr.Status {
		case protocol.WorkerStatusOnline:
			onlineCount++
		case protocol.WorkerStatusBusy:
			busyCount++
		case protocol.WorkerStatusCooldown:
			cooldownCount++
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"routing_policy": rc.RoutingPolicy,
		"global": map[string]any{
			"spent_usd":     rc.SpentUSD,
			"max_spend_usd": rc.MaxSpendUSD,
			"input_tokens":  rc.InputTokens,
			"output_tokens": rc.OutputTokens,
			"total_tokens":  rc.InputTokens + rc.OutputTokens,
			"max_tokens":    rc.MaxTokens,
		},
		"fleet": map[string]any{
			"total_workers":  len(workers),
			"online":         onlineCount,
			"busy":           busyCount,
			"cooldown":       cooldownCount,
			"worker_spend":   totalSpend,
			"worker_in_tok":  totalIn,
			"worker_out_tok": totalOut,
		},
		"workers": workers,
	})
}

func (s *Server) handleRoutingRecommend(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	var req protocol.RoutingRecommendRequest
	_ = readJSON(r, &req)
	recs, err := s.store.RecommendWorkers(r.Context(), req)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"recommendations": recs})
}

// --- Priority 8: Intervention Inbox & Live SSE Stream ---

func (s *Server) buildInterventionInbox(ctx context.Context) []protocol.InboxItem {
	tasks, _ := s.store.ListTasks(ctx)
	collisions, _ := s.store.DetectFileCollisions(ctx)
	collByTask := make(map[string][]protocol.FileCollision)
	for _, c := range collisions {
		collByTask[c.TaskA] = append(collByTask[c.TaskA], c)
		collByTask[c.TaskB] = append(collByTask[c.TaskB], c)
	}

	items := []protocol.InboxItem{}
	for _, t := range tasks {
		if t.State == protocol.TaskStateMerged || t.State == protocol.TaskStateCancelled {
			continue
		}
		switch {
		case t.State == protocol.TaskStateNeedsInput:
			cat := "needs_input"
			reason := nonEmpty(t.LastError, t.Summary)
			if strings.Contains(strings.ToLower(reason), "checkpoint push failed") || strings.Contains(strings.ToLower(t.Summary), "checkpoint push failed") {
				cat = "checkpoint_failed"
			} else if t.MaxReviewRounds > 0 && t.ReviewRounds >= t.MaxReviewRounds {
				cat = "review_limit"
			} else if t.MaxCIFixAttempts > 0 && t.CIFixAttempts >= t.MaxCIFixAttempts {
				cat = "ci_limit"
			}
			items = append(items, protocol.InboxItem{
				TaskID:           t.ID,
				Title:            t.Title,
				Severity:         "critical",
				Category:         cat,
				State:            t.State,
				Reason:           reason,
				AssignedWorkerID: t.AssignedWorkerID,
				PRURL:            t.PRURL,
				SuggestedActions: []string{"answer", "reassign", "retry"},
				UpdatedAt:        t.UpdatedAt,
			})
		case t.State == protocol.TaskStateFailed:
			items = append(items, protocol.InboxItem{
				TaskID:           t.ID,
				Title:            t.Title,
				Severity:         "critical",
				Category:         "failed",
				State:            t.State,
				Reason:           nonEmpty(t.LastError, "task failed"),
				AssignedWorkerID: t.AssignedWorkerID,
				PRURL:            t.PRURL,
				SuggestedActions: []string{"retry", "reassign"},
				UpdatedAt:        t.UpdatedAt,
			})
		case t.NeedsRebase:
			items = append(items, protocol.InboxItem{
				TaskID:           t.ID,
				Title:            t.Title,
				Severity:         "high",
				Category:         "merge_conflict",
				State:            t.State,
				Reason:           "PR has merge conflicts and needs rebase onto " + t.BaseBranch,
				AssignedWorkerID: t.AssignedWorkerID,
				PRURL:            t.PRURL,
				SuggestedActions: []string{"steer", "retry"},
				UpdatedAt:        t.UpdatedAt,
			})
		case len(collByTask[t.ID]) > 0:
			items = append(items, protocol.InboxItem{
				TaskID:           t.ID,
				Title:            t.Title,
				Severity:         "high",
				Category:         "file_collision",
				State:            t.State,
				Reason:           collByTask[t.ID][0].Detail,
				AssignedWorkerID: t.AssignedWorkerID,
				PRURL:            t.PRURL,
				SuggestedActions: []string{"steer", "reassign"},
				UpdatedAt:        t.UpdatedAt,
			})
		case t.State == protocol.TaskStateApproved:
			items = append(items, protocol.InboxItem{
				TaskID:           t.ID,
				Title:            t.Title,
				Severity:         "medium",
				Category:         "awaiting_merge",
				State:            t.State,
				Reason:           "CI green and ready for final approval/merge",
				AssignedWorkerID: t.AssignedWorkerID,
				PRURL:            t.PRURL,
				SuggestedActions: []string{"approve"},
				UpdatedAt:        t.UpdatedAt,
			})
		}
	}
	return items
}

func (s *Server) handleInterventionInbox(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	items := s.buildInterventionInbox(r.Context())
	writeJSON(w, http.StatusOK, map[string]any{"count": len(items), "items": items})
}

func (s *Server) notifySSE(event string) {
	s.sseMu.RLock()
	defer s.sseMu.RUnlock()
	for ch := range s.sseSubs {
		select {
		case ch <- event:
		default:
		}
	}
}

func (s *Server) handleEventStream(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "streaming unsupported"})
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	ch := make(chan string, 16)
	s.sseMu.Lock()
	s.sseSubs[ch] = struct{}{}
	s.sseMu.Unlock()
	defer func() {
		s.sseMu.Lock()
		delete(s.sseSubs, ch)
		s.sseMu.Unlock()
	}()

	_, _ = fmt.Fprintf(w, "event: connected\ndata: {\"ok\":true}\n\n")
	flusher.Flush()

	keepalive := time.NewTicker(15 * time.Second)
	defer keepalive.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case ev := <-ch:
			payload, _ := json.Marshal(map[string]any{"event": ev, "time": time.Now().UTC()})
			_, _ = fmt.Fprintf(w, "event: update\ndata: %s\n\n", payload)
			flusher.Flush()
		case <-keepalive.C:
			_, _ = fmt.Fprintf(w, ": ping\n\n")
			flusher.Flush()
		}
	}
}
