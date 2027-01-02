package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

// Server is a thin MCP JSON-RPC 2.0 stdio server talking to the Hydra Hub over HTTP (FR-03).
// It does NOT spawn local workers.
type Server struct {
	hubURL     string
	authToken  string
	httpClient *http.Client
}

func NewServer(hubURL, authToken string) *Server {
	return &Server{
		hubURL:     strings.TrimRight(hubURL, "/"),
		authToken:  authToken,
		httpClient: &http.Client{Timeout: 30 * time.Second},
	}
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// ServeStdio reads newline-delimited JSON-RPC 2.0 requests from in and writes responses to out.
func (s *Server) ServeStdio(ctx context.Context, in io.Reader, out io.Writer) error {
	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
	enc := json.NewEncoder(out)

	for sc.Scan() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var req rpcRequest
		if err := json.Unmarshal([]byte(line), &req); err != nil {
			_ = enc.Encode(rpcResponse{
				JSONRPC: "2.0",
				Error:   &rpcError{Code: -32700, Message: "parse error: " + err.Error()},
			})
			continue
		}
		// Notifications have no ID and expect no response.
		if len(req.ID) == 0 || string(req.ID) == "null" {
			continue
		}

		resp := s.handleRequest(ctx, req)
		if err := enc.Encode(resp); err != nil {
			return err
		}
	}
	return sc.Err()
}

func (s *Server) handleRequest(ctx context.Context, req rpcRequest) rpcResponse {
	switch req.Method {
	case "initialize":
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"protocolVersion": "2024-11-05",
				"capabilities": map[string]any{
					"tools": map[string]any{},
				},
				"serverInfo": map[string]any{
					"name":    "hydra-orchestrator",
					"version": "1.0.0",
				},
			},
		}

	case "ping":
		return rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{}}

	case "tools/list":
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  map[string]any{"tools": toolDefinitions()},
		}

	case "tools/call":
		var params struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &params); err != nil {
			return rpcResponse{JSONRPC: "2.0", ID: req.ID, Error: &rpcError{Code: -32602, Message: err.Error()}}
		}
		text, isErr := s.callTool(ctx, params.Name, params.Arguments)
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"content": []map[string]any{{"type": "text", "text": text}},
				"isError": isErr,
			},
		}

	default:
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &rpcError{Code: -32601, Message: "method not found: " + req.Method},
		}
	}
}

func (s *Server) callHub(ctx context.Context, method, path string, body any) (string, error) {
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return "", err
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, s.hubURL+path, r)
	if err != nil {
		return "", err
	}
	if s.authToken != "" {
		req.Header.Set("Authorization", "Bearer "+s.authToken)
	}
	req.Header.Set("X-Hydra-Client", "mcp")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode >= 300 {
		return "", fmt.Errorf("hub error (%d): %s", resp.StatusCode, strings.TrimSpace(string(b)))
	}
	// Pretty-print JSON for readability in the commander LLM's context.
	var pretty bytes.Buffer
	if json.Indent(&pretty, b, "", "  ") == nil {
		return pretty.String(), nil
	}
	return string(b), nil
}

func (s *Server) callTool(ctx context.Context, name string, rawArgs json.RawMessage) (string, bool) {
	var args map[string]any
	if len(rawArgs) > 0 {
		_ = json.Unmarshal(rawArgs, &args)
	}
	if args == nil {
		args = map[string]any{}
	}

	var (
		out string
		err error
	)

	switch name {
	case "list_workers":
		out, err = s.callHub(ctx, http.MethodGet, "/api/v1/workers", nil)

	case "get_config":
		out, err = s.callHub(ctx, http.MethodGet, "/api/v1/config", nil)

	case "set_repo":
		out, err = s.callHub(ctx, http.MethodPost, "/api/v1/config", args)

	case "set_default_tags":
		tags, ok := args["default_tags"]
		if !ok || tags == nil {
			tags = []string{}
		}
		out, err = s.callHub(ctx, http.MethodPost, "/api/v1/config", map[string]any{
			"default_tags": tags,
		})

	case "pause_worker":
		id, _ := args["worker_id"].(string)
		if id == "" {
			return "worker_id is required", true
		}
		out, err = s.callHub(ctx, http.MethodPost, "/api/v1/workers/"+id+"/pause", nil)

	case "resume_worker":
		id, _ := args["worker_id"].(string)
		if id == "" {
			return "worker_id is required", true
		}
		out, err = s.callHub(ctx, http.MethodPost, "/api/v1/workers/"+id+"/resume", nil)

	case "set_worker_config":
		id, _ := args["worker_id"].(string)
		if id == "" {
			return "worker_id is required", true
		}
		out, err = s.callHub(ctx, http.MethodPost, "/api/v1/workers/"+id+"/config", args)

	case "wake_worker":
		id, _ := args["worker_id"].(string)
		if id == "" {
			return "worker_id is required", true
		}
		out, err = s.callHub(ctx, http.MethodPost, "/api/v1/workers/"+id+"/wake", nil)

	case "set_budget_and_fallback":
		out, err = s.callHub(ctx, http.MethodPost, "/api/v1/config", args)

	case "reserve_files":
		out, err = s.callHub(ctx, http.MethodPost, "/api/v1/vibe/reservations", args)

	case "release_files":
		out, err = s.callHub(ctx, http.MethodDelete, "/api/v1/vibe/reservations", args)

	case "list_file_reservations":
		out, err = s.callHub(ctx, http.MethodGet, "/api/v1/vibe/reservations", nil)

	case "send_peer_message":
		out, err = s.callHub(ctx, http.MethodPost, "/api/v1/vibe/messages", args)

	case "list_peer_messages":
		q := ""
		if to, _ := args["to"].(string); to != "" {
			q = "?to=" + to
		}
		if unc, _ := args["unconsumed"].(bool); unc {
			if q == "" {
				q = "?unconsumed=1"
			} else {
				q += "&unconsumed=1"
			}
		}
		out, err = s.callHub(ctx, http.MethodGet, "/api/v1/vibe/messages"+q, nil)

	case "ack_peer_message":
		idFloat, _ := args["message_id"].(float64)
		if idFloat <= 0 {
			return "message_id is required", true
		}
		consumer, _ := args["consumer"].(string)
		out, err = s.callHub(ctx, http.MethodPost, fmt.Sprintf("/api/v1/vibe/messages/%d/ack", int64(idFloat)), map[string]any{"consumer": consumer})

	case "list_worker_events":
		var params []string
		if wid, _ := args["worker_id"].(string); wid != "" {
			params = append(params, "worker_id="+wid)
		}
		if lim, _ := args["limit"].(float64); lim > 0 {
			params = append(params, fmt.Sprintf("limit=%d", int(lim)))
		}
		q := ""
		if len(params) > 0 {
			q = "?" + strings.Join(params, "&")
		}
		out, err = s.callHub(ctx, http.MethodGet, "/api/v1/worker-events"+q, nil)

	case "put_knowledge":
		out, err = s.callHub(ctx, http.MethodPost, "/api/v1/vibe/knowledge", args)

	case "list_knowledge":
		out, err = s.callHub(ctx, http.MethodGet, "/api/v1/vibe/knowledge", nil)

	case "get_transcript":
		id, _ := args["task_id"].(string)
		if id == "" {
			return "task_id is required", true
		}
		out, err = s.callHub(ctx, http.MethodGet, "/api/v1/tasks/"+id+"/transcript", nil)

	case "get_vibe_agents_md":
		out, err = s.callHub(ctx, http.MethodGet, "/api/v1/vibe/agents.md", nil)

	case "integrate_tasks":
		out, err = s.callHub(ctx, http.MethodPost, "/api/v1/integrations", args)

	case "intervene_task":
		id, _ := args["task_id"].(string)
		if id == "" {
			return "task_id is required", true
		}
		out, err = s.callHub(ctx, http.MethodPost, "/api/v1/tasks/"+id+"/intervene", args)

	case "intake_issue":
		out, err = s.callHub(ctx, http.MethodPost, "/api/v1/intake/issue", args)

	case "create_workflow":
		out, err = s.callHub(ctx, http.MethodPost, "/api/v1/workflows", args)

	case "list_workflows":
		out, err = s.callHub(ctx, http.MethodGet, "/api/v1/workflows", nil)

	case "list_checkpoints":
		id, _ := args["task_id"].(string)
		if id == "" {
			return "task_id is required", true
		}
		out, err = s.callHub(ctx, http.MethodGet, "/api/v1/tasks/"+id+"/checkpoints", nil)

	case "handoff_task":
		id, _ := args["task_id"].(string)
		if id == "" {
			return "task_id is required", true
		}
		out, err = s.callHub(ctx, http.MethodPost, "/api/v1/tasks/"+id+"/handoff-provider", args)

	case "check_file_collisions":
		out, err = s.callHub(ctx, http.MethodGet, "/api/v1/vibe/collisions", nil)

	case "record_decision":
		if _, ok := args["category"]; !ok {
			args["category"] = "decision"
		}
		out, err = s.callHub(ctx, http.MethodPost, "/api/v1/vibe/knowledge", args)

	case "search_memory":
		var qp []string
		for _, k := range []string{"category", "status", "tag", "q"} {
			if v, _ := args[k].(string); v != "" {
				qp = append(qp, k+"="+v)
			}
		}
		qs := ""
		if len(qp) > 0 {
			qs = "?" + strings.Join(qp, "&")
		}
		out, err = s.callHub(ctx, http.MethodGet, "/api/v1/vibe/knowledge"+qs, nil)

	case "get_fleet_capacity":
		out, err = s.callHub(ctx, http.MethodGet, "/api/v1/routing/capacity", nil)

	case "recommend_worker":
		out, err = s.callHub(ctx, http.MethodPost, "/api/v1/routing/recommend", args)

	case "get_intervention_inbox":
		out, err = s.callHub(ctx, http.MethodGet, "/api/v1/inbox", nil)

	case "list_tasks":
		out, err = s.callHub(ctx, http.MethodGet, "/api/v1/tasks", nil)

	case "dispatch_task":
		out, err = s.callHub(ctx, http.MethodPost, "/api/v1/tasks", args)

	case "dispatch_dag":
		out, err = s.callHub(ctx, http.MethodPost, "/api/v1/dags", args)

	case "get_task_status":
		id, _ := args["task_id"].(string)
		if id == "" {
			return "task_id is required", true
		}
		out, err = s.callHub(ctx, http.MethodGet, "/api/v1/tasks/"+id, nil)

	case "steer_task":
		id, _ := args["task_id"].(string)
		msg, _ := args["message"].(string)
		if id == "" || msg == "" {
			return "task_id and message are required", true
		}
		sender, _ := args["sender"].(string)
		out, err = s.callHub(ctx, http.MethodPost, "/api/v1/tasks/"+id+"/steer", map[string]any{
			"sender":  sender,
			"message": msg,
		})

	case "cancel_task":
		id, _ := args["task_id"].(string)
		if id == "" {
			return "task_id is required", true
		}
		out, err = s.callHub(ctx, http.MethodPost, "/api/v1/tasks/"+id+"/cancel", nil)

	case "approve_and_merge":
		id, _ := args["task_id"].(string)
		if id == "" {
			return "task_id is required", true
		}
		method, _ := args["merge_method"].(string)
		force, _ := args["force"].(bool)
		out, err = s.callHub(ctx, http.MethodPost, "/api/v1/tasks/"+id+"/approve-merge", map[string]any{
			"merge_method": method,
			"force":        force,
		})

	case "post_handoff_note":
		id, _ := args["task_id"].(string)
		note, _ := args["note"].(string)
		author, _ := args["author"].(string)
		if id == "" || note == "" {
			return "task_id and note are required", true
		}
		if author == "" {
			author = "commander"
		}
		out, err = s.callHub(ctx, http.MethodPost, "/api/v1/tasks/"+id+"/handoff", map[string]any{
			"author": author,
			"note":   note,
		})

	case "create_objective":
		// If brief_path is given and brief_content is omitted, read the local file at submission
		// so the Hub persists its content & SHA-256 digest in SQLite for remote workers.
		if bp, _ := args["brief_path"].(string); bp != "" {
			if bc, _ := args["brief_content"].(string); bc == "" {
				b, rerr := os.ReadFile(bp)
				if rerr != nil {
					return fmt.Sprintf("read brief_path %q: %v", bp, rerr), true
				}
				args["brief_content"] = string(b)
				if bs, _ := args["brief_source"].(string); bs == "" {
					args["brief_source"] = bp
				}
			}
		}
		out, err = s.callHub(ctx, http.MethodPost, "/api/v1/objectives", args)

	case "list_objectives":
		out, err = s.callHub(ctx, http.MethodGet, "/api/v1/objectives", nil)

	case "get_objective_status":
		id, _ := args["objective_id"].(string)
		if id == "" {
			return "objective_id is required", true
		}
		out, err = s.callHub(ctx, http.MethodGet, "/api/v1/objectives/"+id, nil)

	case "get_objective_events":
		id, _ := args["objective_id"].(string)
		if id == "" {
			return "objective_id is required", true
		}
		q := ""
		if after, _ := args["after_id"].(float64); after > 0 {
			q = fmt.Sprintf("?after_id=%d", int64(after))
		}
		out, err = s.callHub(ctx, http.MethodGet, "/api/v1/objectives/"+id+"/events"+q, nil)

	case "pause_objective":
		id, _ := args["objective_id"].(string)
		if id == "" {
			return "objective_id is required", true
		}
		out, err = s.callHub(ctx, http.MethodPost, "/api/v1/objectives/"+id+"/pause", args)

	case "resume_objective":
		id, _ := args["objective_id"].(string)
		if id == "" {
			return "objective_id is required", true
		}
		out, err = s.callHub(ctx, http.MethodPost, "/api/v1/objectives/"+id+"/resume", nil)

	case "steer_objective":
		id, _ := args["objective_id"].(string)
		msg, _ := args["message"].(string)
		if id == "" || msg == "" {
			return "objective_id and message are required", true
		}
		out, err = s.callHub(ctx, http.MethodPost, "/api/v1/objectives/"+id+"/steer", args)

	case "cancel_objective":
		id, _ := args["objective_id"].(string)
		if id == "" {
			return "objective_id is required", true
		}
		out, err = s.callHub(ctx, http.MethodPost, "/api/v1/objectives/"+id+"/cancel", args)

	default:
		return "unknown tool: " + name, true
	}

	if err != nil {
		return err.Error(), true
	}
	return out, false
}

func toolDefinitions() []map[string]any {
	return []map[string]any{
		{
			"name":        "list_workers",
			"description": "List all registered remote agent workers, their online/busy/cooldown/paused/offline status, hostnames, supported CLIs, and capability tags.",
			"inputSchema": map[string]any{
				"type":       "object",
				"properties": map[string]any{},
			},
		},
		{
			"name":        "get_config",
			"description": "Get the active default GitHub repo, repo_url, base_branch, and default_tags configured on the Hydra Hub.",
			"inputSchema": map[string]any{
				"type":       "object",
				"properties": map[string]any{},
			},
		},
		{
			"name":        "set_repo",
			"description": "Switch the active default GitHub repository (and optional repo_url / base_branch) for all subsequent tasks without restarting the Hub or workers.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"repo":        map[string]any{"type": "string", "description": "GitHub repository in 'owner/repo' format."},
					"repo_url":    map[string]any{"type": "string", "description": "Optional git clone URL (SSH or HTTPS; auto-derived from repo if omitted)."},
					"base_branch": map[string]any{"type": "string", "description": "Optional default base branch (default: 'main')."},
				},
				"required": []string{"repo"},
			},
		},
		{
			"name":        "set_default_tags",
			"description": "Switch the default worker routing tags (e.g. ['agy', 'alice'] or ['claude']) applied to subsequent untagged tasks. Pass an empty array [] to clear and allow any online worker.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"default_tags": map[string]any{
						"type":        "array",
						"items":       map[string]any{"type": "string"},
						"description": "Default capability/host tags (e.g. ['agy', 'alice']). Empty [] clears the default.",
					},
				},
				"required": []string{"default_tags"},
			},
		},
		{
			"name":        "pause_worker",
			"description": "Pause a specific worker (e.g. 'alice-codex') so it stops claiming new tasks without restarting its process.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"worker_id": map[string]any{"type": "string", "description": "Worker ID to pause (from list_workers)."},
				},
				"required": []string{"worker_id"},
			},
		},
		{
			"name":        "resume_worker",
			"description": "Resume a previously paused worker so it can claim new tasks again.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"worker_id": map[string]any{"type": "string", "description": "Worker ID to resume (from list_workers)."},
				},
				"required": []string{"worker_id"},
			},
		},
		{
			"name":        "list_tasks",
			"description": "List all tasks managed by the Hydra Control Plane.",
			"inputSchema": map[string]any{
				"type":       "object",
				"properties": map[string]any{},
			},
		},
		{
			"name":        "dispatch_task",
			"description": "Enqueue a task or multi-stage pipeline (e.g. implement[codex] -> review[claude] -> merge) onto the distributed worker fleet.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"title":          map[string]any{"type": "string", "description": "Short task title (used for PR title)."},
					"prompt":         map[string]any{"type": "string", "description": "Detailed engineering specification for the worker."},
					"required_tags":  map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Capability tags required for the implementing worker (e.g. ['codex'])."},
					"base_branch":    map[string]any{"type": "string", "description": "Git base branch (default: 'main')."},
					"repo":           map[string]any{"type": "string", "description": "Optional GitHub repo 'owner/repo' (defaults to Hub default)."},
					"depends_on":     map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Optional upstream task IDs that must be MERGED before this task can be claimed."},
					"target_files":   map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Optional file paths or globs this task will modify; checked against active reservations before claim and auto-reserved on claim."},
					"verify_command": map[string]any{"type": "string", "description": "Optional shell command executed by the worker to independently verify tests/builds before submitting."},
					"pipeline": map[string]any{
						"type":        "array",
						"description": "Optional multi-stage pipeline: [{kind: 'implement'|'review'|'merge', required_tags: [...]}].",
						"items": map[string]any{
							"type": "object",
							"properties": map[string]any{
								"kind":          map[string]any{"type": "string", "enum": []string{"implement", "review", "merge"}},
								"required_tags": map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
								"prompt":        map[string]any{"type": "string"},
							},
							"required": []string{"kind"},
						},
					},
				},
				"required": []string{"title", "prompt"},
			},
		},
		{
			"name":        "dispatch_dag",
			"description": "Atomically dispatch a multi-task dependency graph (DAG). Tasks declare symbolic refs and depends_on; downstream tasks stay queued until all upstream dependencies are MERGED, and cycles are rejected.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"base_branch": map[string]any{"type": "string", "description": "Default Git base branch for all tasks (default: 'main')."},
					"repo":        map[string]any{"type": "string", "description": "Optional default GitHub repo 'owner/repo'."},
					"tasks": map[string]any{
						"type": "array",
						"items": map[string]any{
							"type": "object",
							"properties": map[string]any{
								"ref":            map[string]any{"type": "string", "description": "Local symbolic ID (e.g. 'schema', 'api', 'ui') referenced by depends_on."},
								"title":          map[string]any{"type": "string"},
								"prompt":         map[string]any{"type": "string"},
								"required_tags":  map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
								"depends_on":     map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Symbolic refs within this DAG or existing task IDs."},
								"target_files":   map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Optional file paths or globs this task will modify; checked against active reservations before claim."},
								"verify_command": map[string]any{"type": "string", "description": "Optional shell command executed by the worker to independently verify tests/builds before submitting."},
								"pipeline":       map[string]any{"type": "array", "items": map[string]any{"type": "object"}},
							},
							"required": []string{"ref", "title", "prompt"},
						},
					},
				},
				"required": []string{"tasks"},
			},
		},
		{
			"name":        "get_task_status",
			"description": "Get the current state, assigned worker, Git branch, commit SHA, PR URL, CI status, and latest summary for a task.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"task_id": map[string]any{"type": "string"},
				},
				"required": []string{"task_id"},
			},
		},
		{
			"name":        "steer_task",
			"description": "Inject real-time mid-turn feedback or instructions into the active worker's session.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"task_id": map[string]any{"type": "string"},
					"message": map[string]any{"type": "string"},
					"sender":  map[string]any{"type": "string"},
				},
				"required": []string{"task_id", "message"},
			},
		},
		{
			"name":        "cancel_task",
			"description": "Interrupt the active worker and cancel the task, releasing its lease.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"task_id": map[string]any{"type": "string"},
				},
				"required": []string{"task_id"},
			},
		},
		{
			"name":        "approve_and_merge",
			"description": "Trigger the Control Plane to merge the task's Pull Request once CI is green.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"task_id":      map[string]any{"type": "string"},
					"merge_method": map[string]any{"type": "string", "enum": []string{"squash", "merge", "rebase"}},
					"force":        map[string]any{"type": "boolean"},
				},
				"required": []string{"task_id"},
			},
		},
		{
			"name":        "post_handoff_note",
			"description": "Persist a durable cross-agent architectural note or handoff brief to the PR and orphan agent-state branch.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"task_id": map[string]any{"type": "string"},
					"note":    map[string]any{"type": "string"},
					"author":  map[string]any{"type": "string"},
				},
				"required": []string{"task_id", "note"},
			},
		},
		{
			"name":        "set_worker_config",
			"description": "Live-switch a worker's model, reassign its profile/tags, or set its spending limit without restarting.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"worker_id":     map[string]any{"type": "string"},
					"model":         map[string]any{"type": "string"},
					"profile":       map[string]any{"type": "string"},
					"tags":          map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
					"max_spend_usd": map[string]any{"type": "number"},
				},
				"required": []string{"worker_id"},
			},
		},
		{
			"name":        "wake_worker",
			"description": "Immediately wake an idle worker over WebSocket so it claims work or reads peer messages without waiting for poll interval.",
			"inputSchema": map[string]any{
				"type":       "object",
				"properties": map[string]any{"worker_id": map[string]any{"type": "string"}},
				"required":   []string{"worker_id"},
			},
		},
		{
			"name":        "set_budget_and_fallback",
			"description": "Configure Hub spending limit (max_spend_usd), default_model, engine fallback_order (e.g. ['claude','agy','codex']), and autonomous issue_intake_label.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"max_spend_usd":      map[string]any{"type": "number"},
					"default_model":      map[string]any{"type": "string"},
					"fallback_order":     map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
					"issue_intake_label": map[string]any{"type": "string"},
				},
			},
		},
		{
			"name":        "reserve_files",
			"description": "Reserve file/directory paths in .vibe/ownership before editing to prevent overlapping modifications by competing agents.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"worker_id":   map[string]any{"type": "string"},
					"task_id":     map[string]any{"type": "string"},
					"paths":       map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
					"ttl_seconds": map[string]any{"type": "integer"},
				},
				"required": []string{"task_id", "paths"},
			},
		},
		{
			"name":        "release_files",
			"description": "Release file reservations held by a task.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"task_id": map[string]any{"type": "string"},
					"paths":   map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				},
				"required": []string{"task_id"},
			},
		},
		{
			"name":        "list_file_reservations",
			"description": "List all active .vibe file ownership locks across the fleet.",
			"inputSchema": map[string]any{"type": "object", "properties": map[string]any{}},
		},
		{
			"name":        "send_peer_message",
			"description": "Send a direct or broadcast ('*') .vibe peer message between agents, optionally waking the target worker.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"from":  map[string]any{"type": "string"},
					"to":    map[string]any{"type": "string"},
					"topic": map[string]any{"type": "string"},
					"body":  map[string]any{"type": "string"},
					"wake":  map[string]any{"type": "boolean"},
				},
				"required": []string{"body"},
			},
		},
		{
			"name":        "list_peer_messages",
			"description": "List .vibe peer messages (optionally filtered by recipient or unconsumed only).",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"to":         map[string]any{"type": "string"},
					"unconsumed": map[string]any{"type": "boolean"},
				},
			},
		},
		{
			"name":        "ack_peer_message",
			"description": "Confirm consumption of a .vibe peer message.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"message_id": map[string]any{"type": "integer"},
					"consumer":   map[string]any{"type": "string"},
				},
				"required": []string{"message_id"},
			},
		},
		{
			"name":        "list_worker_events",
			"description": "List recent high-signal worker lifecycle and diagnostic events (wakes, peer replies, driver errors, stalls, WS disconnects) without SSHing to workers.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"worker_id": map[string]any{"type": "string"},
					"limit":     map[string]any{"type": "integer"},
				},
			},
		},
		{
			"name":        "put_knowledge",
			"description": "Store persistent shared knowledge in .vibe/knowledge synced across all machines.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"key":    map[string]any{"type": "string"},
					"value":  map[string]any{"type": "string"},
					"author": map[string]any{"type": "string"},
				},
				"required": []string{"key", "value"},
			},
		},
		{
			"name":        "list_knowledge",
			"description": "List all persistent shared knowledge entries in .vibe/knowledge.",
			"inputSchema": map[string]any{"type": "object", "properties": map[string]any{}},
		},
		{
			"name":        "get_transcript",
			"description": "Inspect the normalized cross-provider conversation transcript for a task.",
			"inputSchema": map[string]any{
				"type":       "object",
				"properties": map[string]any{"task_id": map[string]any{"type": "string"}},
				"required":   []string{"task_id"},
			},
		},
		{
			"name":        "get_vibe_agents_md",
			"description": "Get the current minified .vibe/AGENTS.md shared context.",
			"inputSchema": map[string]any{"type": "object", "properties": map[string]any{}},
		},
		{
			"name":        "integrate_tasks",
			"description": "Combine multiple parallel task branches into a single integration task that runs integrated tests and verifies exact HEAD SHA before merge.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"title":         map[string]any{"type": "string"},
					"task_ids":      map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
					"base_branch":   map[string]any{"type": "string"},
					"required_tags": map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
					"test_command":  map[string]any{"type": "string"},
				},
				"required": []string{"task_ids"},
			},
		},
		{
			"name":        "intervene_task",
			"description": "Human-in-the-loop intervention on a task: action='answer'|'steer'|'reassign'|'retry'|'approve'.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"task_id":       map[string]any{"type": "string"},
					"action":        map[string]any{"type": "string", "enum": []string{"answer", "steer", "reassign", "retry", "approve"}},
					"message":       map[string]any{"type": "string"},
					"reassign_tags": map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
					"model":         map[string]any{"type": "string"},
				},
				"required": []string{"task_id", "action"},
			},
		},
		{
			"name":        "intake_issue",
			"description": "Autonomously turn a GitHub issue into an orchestrated Hydra task.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"number":        map[string]any{"type": "integer"},
					"title":         map[string]any{"type": "string"},
					"body":          map[string]any{"type": "string"},
					"repo":          map[string]any{"type": "string"},
					"required_tags": map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				},
				"required": []string{"title"},
			},
		},
		{
			"name":        "create_workflow",
			"description": "Subscribe an event-driven workflow rule (e.g. on DEPLOYMENT_FAILED, TASK_FAILED, COOLDOWN_REQUEUE, ISSUE_OPENED, NEEDS_INPUT).",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"name":            map[string]any{"type": "string"},
					"event_type":      map[string]any{"type": "string"},
					"target_worker":   map[string]any{"type": "string"},
					"target_tags":     map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
					"action":          map[string]any{"type": "string", "enum": []string{"dispatch_task", "send_message", "wake"}},
					"prompt_template": map[string]any{"type": "string"},
				},
				"required": []string{"event_type", "action"},
			},
		},
		{
			"name":        "list_workflows",
			"description": "List all registered event-driven workflow rules.",
			"inputSchema": map[string]any{"type": "object", "properties": map[string]any{}},
		},
		{
			"name":        "list_checkpoints",
			"description": "List all durable git recovery checkpoints recorded for a task (cooldown, stall, crash, submitted, manual).",
			"inputSchema": map[string]any{
				"type":       "object",
				"properties": map[string]any{"task_id": map[string]any{"type": "string"}},
				"required":   []string{"task_id"},
			},
		},
		{
			"name":        "handoff_task",
			"description": "Perform a provider-independent conversation and code handoff to another provider/tags/model, preserving transcript and git checkpoint.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"task_id":       map[string]any{"type": "string"},
					"target_tags":   map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
					"target_model":  map[string]any{"type": "string"},
					"note":          map[string]any{"type": "string"},
					"from_provider": map[string]any{"type": "string"},
				},
				"required": []string{"task_id"},
			},
		},
		{
			"name":        "check_file_collisions",
			"description": "Detect active file reservation overlaps and concurrent edits across in-flight tasks.",
			"inputSchema": map[string]any{"type": "object", "properties": map[string]any{}},
		},
		{
			"name":        "record_decision",
			"description": "Record a shared Architectural Decision Record (ADR) or project memory entry synced across all workers.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"key":        map[string]any{"type": "string"},
					"value":      map[string]any{"type": "string"},
					"category":   map[string]any{"type": "string", "enum": []string{"decision", "architecture", "convention", "gotcha", "fact"}},
					"status":     map[string]any{"type": "string", "enum": []string{"PROPOSED", "ACCEPTED", "SUPERSEDED"}},
					"rationale":  map[string]any{"type": "string"},
					"supersedes": map[string]any{"type": "string"},
					"tags":       map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
					"author":     map[string]any{"type": "string"},
				},
				"required": []string{"key", "value"},
			},
		},
		{
			"name":        "search_memory",
			"description": "Search shared architectural decisions and project memory by category, status, tag, or free-text query.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"category": map[string]any{"type": "string"},
					"status":   map[string]any{"type": "string"},
					"tag":      map[string]any{"type": "string"},
					"q":        map[string]any{"type": "string"},
				},
			},
		},
		{
			"name":        "get_fleet_capacity",
			"description": "Inspect fleet subscription capacity, token consumption, spend limits, and worker health telemetry.",
			"inputSchema": map[string]any{"type": "object", "properties": map[string]any{}},
		},
		{
			"name":        "recommend_worker",
			"description": "Intelligently score and rank eligible workers by remaining budget/token capacity, cooldown history, and routing policy.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"required_tags": map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
					"complexity":    map[string]any{"type": "string", "enum": []string{"low", "medium", "high"}},
					"policy":        map[string]any{"type": "string", "enum": []string{"balanced", "cheapest", "highest_capacity"}},
				},
			},
		},
		{
			"name":        "get_intervention_inbox",
			"description": "Fetch the prioritized Intervention Inbox of tasks needing human attention (NEEDS_INPUT, FAILED, awaiting merge, merge conflicts, file collisions).",
			"inputSchema": map[string]any{"type": "object", "properties": map[string]any{}},
		},
		{
			"name":        "create_objective",
			"description": "Submit a durable Hub-owned objective (or dry_run=true preview). Commits to SQLite and returns an objective_id immediately so the calling session can close while Hydra keeps working.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"goal":                map[string]any{"type": "string", "description": "Plain-language objective goal."},
					"profile":             map[string]any{"type": "string", "enum": []string{"general", "stabilise"}, "description": "Execution profile (default: general)."},
					"repo":                map[string]any{"type": "string", "description": "GitHub repo 'owner/repo'."},
					"repo_url":            map[string]any{"type": "string", "description": "Optional git clone URL."},
					"base_branch":         map[string]any{"type": "string", "description": "Base branch (default: main)."},
					"scope":               map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
					"completion_criteria": map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
					"required_tags":       map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
					"brief_content":       map[string]any{"type": "string", "description": "Inline audit/methodology brief persisted in SQLite."},
					"brief_path":          map[string]any{"type": "string", "description": "Local path to brief file read at submission and persisted in SQLite."},
					"review_policy":       map[string]any{"type": "string", "enum": []string{"adaptive", "distinct_worker", "distinct_provider", "human_approval"}},
					"review_wait_seconds": map[string]any{"type": "integer"},
					"auto_merge":          map[string]any{"type": "boolean", "description": "Explicitly authorise one-at-a-time PR merges (default: false / pr_only)."},
					"merge_policy":        map[string]any{"type": "string", "enum": []string{"pr_only", "auto_merge"}},
					"mandatory_checks":    map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
					"deployment_policy":   map[string]any{"type": "object"},
					"budget":              map[string]any{"type": "object"},
					"request_key":         map[string]any{"type": "string", "description": "Idempotency key to prevent duplicate objectives on retry."},
					"dry_run":             map[string]any{"type": "boolean", "description": "Read-only preview of topology, checks, review fallback, and release policy."},
				},
				"required": []string{"goal"},
			},
		},
		{
			"name":        "list_objectives",
			"description": "List all durable Hub-owned objectives.",
			"inputSchema": map[string]any{"type": "object", "properties": map[string]any{}},
		},
		{
			"name":        "get_objective_status",
			"description": "Inspect a durable objective's current state, phase, revision, wait reason, findings, audits, child tasks, and resolved topology.",
			"inputSchema": map[string]any{
				"type":       "object",
				"properties": map[string]any{"objective_id": map[string]any{"type": "string"}},
				"required":   []string{"objective_id"},
			},
		},
		{
			"name":        "get_objective_events",
			"description": "Fetch durable event history for an objective.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"objective_id": map[string]any{"type": "string"},
					"after_id":     map[string]any{"type": "integer"},
				},
				"required": []string{"objective_id"},
			},
		},
		{
			"name":        "pause_objective",
			"description": "Pause a durable objective so no new phases or merges are dispatched until resumed.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"objective_id": map[string]any{"type": "string"},
					"reason":       map[string]any{"type": "string"},
				},
				"required": []string{"objective_id"},
			},
		},
		{
			"name":        "resume_objective",
			"description": "Resume a paused durable objective.",
			"inputSchema": map[string]any{
				"type":       "object",
				"properties": map[string]any{"objective_id": map[string]any{"type": "string"}},
				"required":   []string{"objective_id"},
			},
		},
		{
			"name":        "steer_objective",
			"description": "Add durable steering guidance to an objective and increment its revision.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"objective_id": map[string]any{"type": "string"},
					"message":      map[string]any{"type": "string"},
					"sender":       map[string]any{"type": "string"},
				},
				"required": []string{"objective_id", "message"},
			},
		},
		{
			"name":        "cancel_objective",
			"description": "Cancel a durable objective and interrupt all of its active child tasks.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"objective_id": map[string]any{"type": "string"},
					"reason":       map[string]any{"type": "string"},
				},
				"required": []string{"objective_id"},
			},
		},
	}
}
