package hub

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/mustaphaabiola/hydra/internal/protocol"
	"net/http"
	"strconv"
	"strings"
)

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
