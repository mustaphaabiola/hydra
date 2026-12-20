package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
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
	}
}
