package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mustaphaabiola/hydra/internal/github"
	"github.com/mustaphaabiola/hydra/internal/hub"
	"github.com/mustaphaabiola/hydra/internal/mcp"
	"github.com/mustaphaabiola/hydra/internal/protocol"
	"github.com/mustaphaabiola/hydra/internal/store"
	"github.com/mustaphaabiola/hydra/internal/worker"
)

type mockGH struct {
	mu      sync.Mutex
	ciState string
	merged  map[int]bool
	prs     map[string]*github.PRInfo
	nextPR  int
}

func newMockGH() *mockGH {
	return &mockGH{
		ciState: "success",
		merged:  make(map[int]bool),
		prs:     make(map[string]*github.PRInfo),
		nextPR:  1,
	}
}

func (m *mockGH) CreateOrUpdatePR(_ context.Context, _, head, _, _, _ string) (*github.PRInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if pr, ok := m.prs[head]; ok {
		return pr, nil
	}
	pr := &github.PRInfo{
		Number:  m.nextPR,
		HTMLURL: "https://github.com/acme/hydra-demo/pull/" + string(rune('0'+m.nextPR)),
		State:   "open",
	}
	m.nextPR++
	m.prs[head] = pr
	return pr, nil
}

func (m *mockGH) GetCIStatus(_ context.Context, _, _ string) (*github.CIResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return &github.CIResult{State: m.ciState, Summary: "mock CI " + m.ciState}, nil
}

func (m *mockGH) GetPR(_ context.Context, _ string, prNumber int) (*github.PRInfo, error) {
	t := true
	return &github.PRInfo{Number: prNumber, Mergeable: &t, MergeableState: "clean"}, nil
}

func (m *mockGH) MergePR(_ context.Context, _ string, prNumber int, _ string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.merged[prNumber] = true
	return nil
}

func (m *mockGH) PostPRComment(_ context.Context, _ string, _ int, _ string) error { return nil }
func (m *mockGH) WriteAgentState(_ context.Context, _, _, _, _ string) error       { return nil }

func runGitCmd(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func initTestBareRepo(t *testing.T) string {
	t.Helper()
	tmp := t.TempDir()
	bare := filepath.Join(tmp, "origin.git")
	seed := filepath.Join(tmp, "seed")
	runGitCmd(t, tmp, "init", "--bare", "-b", "main", bare)
	runGitCmd(t, tmp, "clone", bare, seed)
	runGitCmd(t, seed, "config", "user.name", "seed")
	runGitCmd(t, seed, "config", "user.email", "seed@hydra.local")
	_ = os.WriteFile(filepath.Join(seed, "README.md"), []byte("# Demo\n"), 0o644)
	runGitCmd(t, seed, "add", ".")
	runGitCmd(t, seed, "commit", "-m", "initial")
	runGitCmd(t, seed, "push", "-u", "origin", "main")
	return bare
}

func writeExec(t *testing.T, dir, name, content string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(content), 0o755); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
	return p
}

func callMCPTool(t *testing.T, srv *mcp.Server, name string, args map[string]any) string {
	t.Helper()
	req := map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      name,
			"arguments": args,
		},
	}
	inBytes, _ := json.Marshal(req)
	var out bytes.Buffer
	if err := srv.ServeStdio(context.Background(), bytes.NewReader(append(inBytes, '\n')), &out); err != nil {
		t.Fatalf("mcp serve: %v", err)
	}
	var resp struct {
		Result struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
			IsError bool `json:"isError"`
		} `json:"result"`
	}
	if err := json.Unmarshal(out.Bytes(), &resp); err != nil {
		t.Fatalf("decode mcp resp: %v (%s)", err, out.String())
	}
	if resp.Result.IsError || len(resp.Result.Content) == 0 {
		t.Fatalf("mcp tool %s error: %s", name, out.String())
	}
	return resp.Result.Content[0].Text
}

// TestV1MVPAcceptanceCriteria verifies all 4 V1 MVP Acceptance Criteria end-to-end.
func TestV1MVPAcceptanceCriteria(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	bareRepo := initTestBareRepo(t)
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	gh := newMockGH()
	quietLog := log.New(io.Discard, "", 0)
	hubSrv := hub.NewServer(st, hub.Config{
		AuthToken:     "e2e-token",
		DefaultRepo:   "acme/hydra-demo",
		LeaseDuration: 30 * time.Second,
		PollInterval:  100 * time.Millisecond,
		GitHub:        gh,
		Logger:        quietLog,
	})
	ts := httptest.NewServer(hubSrv.Handler())
	defer ts.Close()
	go hubSrv.RunScheduler(ctx)

	scriptsDir := t.TempDir()

	// Fake Codex CLI: creates a file in workspace, waits for optional mid-turn turn/steer, or simulates COOLDOWN when prompt says "SIMULATE_COOLDOWN".
	fakeCodex := writeExec(t, scriptsDir, "fake-codex", `#!/usr/bin/env python3
import json, os, sys

wait_steer = False
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    mid = msg.get("id")
    method = msg.get("method")
    if method == "initialize":
        print(json.dumps({"id": mid, "result": {"serverInfo": {"name": "fake-codex"}}}), flush=True)
    elif method == "thread/start":
        print(json.dumps({"id": mid, "result": {"threadId": "thr_e2e"}}), flush=True)
    elif method == "turn/start":
        prompt = msg["params"]["input"][0]["text"]
        print(json.dumps({"id": mid, "result": {"turnId": "turn_1"}}), flush=True)
        if "SIMULATE_COOLDOWN" in prompt and not os.path.exists("part1.txt"):
            # Worker A writes partial progress, then hits OAuth rate limit (COOLDOWN).
            with open("part1.txt", "w") as f:
                f.write("partial work by worker A\n")
            print(json.dumps({"method": "turn/completed", "params": {"status": "failed", "error": "HTTP 429 rate limit exceeded Retry-After: 300"}}), flush=True)
            break
        elif "WAIT_FOR_STEER" in prompt:
            with open("feature.txt", "w") as f:
                f.write("initial implementation\n")
            print(json.dumps({"method": "item/agentMessage/delta", "params": {"delta": "implemented base feature"}}), flush=True)
            wait_steer = True
        else:
            fname = "part2.txt" if os.path.exists("part1.txt") else f"work_{os.getpid()}.txt"
            with open(fname, "w") as f:
                f.write("completed work\n")
            print(json.dumps({"method": "item/agentMessage/delta", "params": {"delta": "done " + fname}}), flush=True)
            print(json.dumps({"method": "turn/completed", "params": {"status": "completed"}}), flush=True)
            break
    elif method == "turn/steer" and wait_steer:
        steer_text = msg["params"]["input"][0]["text"]
        with open("feature.txt", "a") as f:
            f.write("steered: " + steer_text + "\n")
        print(json.dumps({"id": mid, "result": {"ok": True}}), flush=True)
        print(json.dumps({"method": "item/agentMessage/delta", "params": {"delta": " + applied steer"}}), flush=True)
        print(json.dumps({"method": "turn/completed", "params": {"status": "completed"}}), flush=True)
        break
`)

	// Fake Claude Reviewer CLI: approves once feature.txt contains the steered content.
	fakeClaude := writeExec(t, scriptsDir, "fake-claude", `#!/usr/bin/env python3
import json, os, sys

print(json.dumps({"type": "system", "subtype": "init", "session_id": "cl_e2e"}), flush=True)
for line in sys.stdin:
    if not line.strip():
        continue
    content = open("feature.txt").read() if os.path.exists("feature.txt") else ""
    bt = chr(96) * 3
    if "steered:" in content:
        res = f'Verified diff.\n{bt}json\n{{"verdict":"APPROVED","summary":"Steered changes verified"}}\n{bt}'
    else:
        res = f'Missing steer.\n{bt}json\n{{"verdict":"CHANGES_REQUESTED","summary":"Missing steered update"}}\n{bt}'
    print(json.dumps({"type": "result", "subtype": "success", "session_id": "cl_e2e", "result": res}), flush=True)
    break
`)

	// Start 2 Codex workers (separate accounts) + 1 Claude reviewer worker.
	wCodexA := worker.NewListener(worker.Config{
		WorkerID: "codex-a", HubURL: ts.URL, AuthToken: "e2e-token",
		CLI: "codex", Binary: fakeCodex, Tags: []string{"codex", "chatgpt-oauth"},
		RepoURL: bareRepo, WorkDir: filepath.Join(t.TempDir(), "ws-codex-a"),
		HeartbeatInterval: 200 * time.Millisecond, PollInterval: 80 * time.Millisecond, Logger: quietLog,
	})
	wCodexB := worker.NewListener(worker.Config{
		WorkerID: "codex-b", HubURL: ts.URL, AuthToken: "e2e-token",
		CLI: "codex", Binary: fakeCodex, Tags: []string{"codex", "chatgpt-oauth"},
		RepoURL: bareRepo, WorkDir: filepath.Join(t.TempDir(), "ws-codex-b"),
		HeartbeatInterval: 200 * time.Millisecond, PollInterval: 80 * time.Millisecond, Logger: quietLog,
	})
	wClaude := worker.NewListener(worker.Config{
		WorkerID: "claude-rev", HubURL: ts.URL, AuthToken: "e2e-token",
		CLI: "claude", Binary: fakeClaude, Tags: []string{"claude", "reviewer"},
		RepoURL: bareRepo, WorkDir: filepath.Join(t.TempDir(), "ws-claude"),
		HeartbeatInterval: 200 * time.Millisecond, PollInterval: 80 * time.Millisecond, Logger: quietLog,
	})

	go func() { _ = wCodexA.Run(ctx) }()
	go func() { _ = wCodexB.Run(ctx) }()
	go func() { _ = wClaude.Run(ctx) }()

	mcpSrv := mcp.NewServer(ts.URL, "e2e-token")

	// Wait for all 3 workers to register (Acceptance Criterion 1: MCP list_workers).
	waitUntil(t, 5*time.Second, func() bool {
		out := callMCPTool(t, mcpSrv, "list_workers", nil)
		return strings.Contains(out, "codex-a") && strings.Contains(out, "codex-b") && strings.Contains(out, "claude-rev")
	})

	// --- Acceptance Criterion 3: Cross-Agent Pipeline + Mid-Turn turn/steer + CI + Review + Merge ---
	dispatchedJSON := callMCPTool(t, mcpSrv, "dispatch_task", map[string]any{
		"title":  "Cross-agent steered feature",
		"prompt": "WAIT_FOR_STEER implement feature",
		"pipeline": []map[string]any{
			{"kind": "implement", "required_tags": []string{"codex"}},
			{"kind": "review", "required_tags": []string{"claude", "reviewer"}},
			{"kind": "merge"},
		},
	})
	var pipeTask protocol.Task
	_ = json.Unmarshal([]byte(dispatchedJSON), &pipeTask)

	// Wait until a Codex worker is actively RUNNING the task.
	waitUntil(t, 5*time.Second, func() bool {
		stJSON := callMCPTool(t, mcpSrv, "get_task_status", map[string]any{"task_id": pipeTask.ID})
		var cur protocol.Task
		_ = json.Unmarshal([]byte(stJSON), &cur)
		return cur.State == protocol.TaskStateRunning
	})

	// Inject mid-turn steer over WebSocket (NFR-02: <3s steering delivery latency).
	steerStart := time.Now()
	steerResp := callMCPTool(t, mcpSrv, "steer_task", map[string]any{
		"task_id": pipeTask.ID,
		"message": "include edge-case validation",
	})
	if !strings.Contains(steerResp, `"pushed_live_ws": true`) {
		t.Fatalf("expected live WS steer delivery, got %s", steerResp)
	}
	// Verify steer delivery + driver ACK completes in <3s (NFR-02).
	waitUntil(t, 3*time.Second, func() bool {
		pending, _ := st.GetPendingSteers(ctx, pipeTask.ID)
		return len(pending) == 0
	})
	if steerLatency := time.Since(steerStart); steerLatency >= 3*time.Second {
		t.Fatalf("steer delivery exceeded NFR-02 3s budget: %v", steerLatency)
	}

	// Wait for full pipeline completion: Codex -> CI -> Claude Review -> Auto-Merge.
	waitUntil(t, 15*time.Second, func() bool {
		stJSON := callMCPTool(t, mcpSrv, "get_task_status", map[string]any{"task_id": pipeTask.ID})
		var cur protocol.Task
		_ = json.Unmarshal([]byte(stJSON), &cur)
		return cur.State == protocol.TaskStateMerged
	})

	// --- Acceptance Criterion 4: Cooldown Failover (Worker A -> Worker B resuming from pushed commit) ---
	cdJSON := callMCPTool(t, mcpSrv, "dispatch_task", map[string]any{
		"title":         "Failover resilient task",
		"prompt":        "SIMULATE_COOLDOWN do multi-part work",
		"required_tags": []string{"codex"},
	})
	var cdTask protocol.Task
	_ = json.Unmarshal([]byte(cdJSON), &cdTask)

	// Task should hit COOLDOWN on the first Codex worker, push part1.txt, failover to the second Codex worker,
	// add part2.txt on the same branch, pass CI, and reach APPROVED!
	waitUntil(t, 10*time.Second, func() bool {
		stJSON := callMCPTool(t, mcpSrv, "get_task_status", map[string]any{"task_id": cdTask.ID})
		var cur protocol.Task
		_ = json.Unmarshal([]byte(stJSON), &cur)
		cdTask = cur
		return cur.State == protocol.TaskStateApproved
	})

	// Verify both part1.txt (Worker A) and part2.txt (Worker B) exist on the task branch in bareRepo!
	verifyDir := t.TempDir()
	runGitCmd(t, verifyDir, "clone", "-b", cdTask.Branch, bareRepo, "check")
	if _, err := os.Stat(filepath.Join(verifyDir, "check", "part1.txt")); err != nil {
		t.Fatalf("expected part1.txt from Worker A on failover branch %s", cdTask.Branch)
	}
	if _, err := os.Stat(filepath.Join(verifyDir, "check", "part2.txt")); err != nil {
		t.Fatalf("expected part2.txt from Worker B on failover branch %s", cdTask.Branch)
	}

	// Verify approve_and_merge MCP tool merges the failover task cleanly.
	mergeOut := callMCPTool(t, mcpSrv, "approve_and_merge", map[string]any{"task_id": cdTask.ID})
	if !strings.Contains(mergeOut, `"state": "MERGED"`) {
		t.Fatalf("expected MERGED from approve_and_merge, got %s", mergeOut)
	}

	// --- Acceptance Criterion 2: Parallel execution on separate branches (no collisions) ---
	// Recover any cooled-down worker so both Codex workers can run in parallel.
	_, _ = st.RecoverCooledDownWorkers(ctx, time.Now().UTC().Add(1*time.Hour))

	var pTasks [2]protocol.Task
	for i := 0; i < 2; i++ {
		out := callMCPTool(t, mcpSrv, "dispatch_task", map[string]any{
			"title":         "Parallel task",
			"prompt":        "create isolated file",
			"required_tags": []string{"codex"},
		})
		_ = json.Unmarshal([]byte(out), &pTasks[i])
	}
	waitUntil(t, 10*time.Second, func() bool {
		var done int
		for i := 0; i < 2; i++ {
			stJSON := callMCPTool(t, mcpSrv, "get_task_status", map[string]any{"task_id": pTasks[i].ID})
			var cur protocol.Task
			_ = json.Unmarshal([]byte(stJSON), &cur)
			pTasks[i] = cur
			if cur.State == protocol.TaskStateApproved {
				done++
			}
		}
		return done == 2
	})
	if pTasks[0].Branch == "" || pTasks[1].Branch == "" || pTasks[0].Branch == pTasks[1].Branch {
		t.Fatalf("expected distinct task branches, got %q and %q", pTasks[0].Branch, pTasks[1].Branch)
	}

	// --- Cross-Task DAG: root -> (branchA, branchB) dispatched atomically via MCP dispatch_dag ---
	dagOut := callMCPTool(t, mcpSrv, "dispatch_dag", map[string]any{
		"tasks": []map[string]any{
			{
				"ref":   "root",
				"title": "DAG Root",
				"prompt": "build foundation",
				"pipeline": []map[string]any{
					{"kind": "implement", "required_tags": []string{"codex"}},
					{"kind": "merge"},
				},
			},
			{
				"ref":        "child-1",
				"title":      "DAG Child 1",
				"prompt":     "build child 1",
				"depends_on": []string{"root"},
				"pipeline": []map[string]any{
					{"kind": "implement", "required_tags": []string{"codex"}},
					{"kind": "merge"},
				},
			},
			{
				"ref":        "child-2",
				"title":      "DAG Child 2",
				"prompt":     "build child 2",
				"depends_on": []string{"root"},
				"pipeline": []map[string]any{
					{"kind": "implement", "required_tags": []string{"codex"}},
					{"kind": "merge"},
				},
			},
		},
	})
	var dagResp protocol.DispatchDAGResponse
	if err := json.Unmarshal([]byte(dagOut), &dagResp); err != nil {
		t.Fatalf("decode dag resp: %v", err)
	}
	waitUntil(t, 12*time.Second, func() bool {
		for _, id := range dagResp.RefMap {
			stJSON := callMCPTool(t, mcpSrv, "get_task_status", map[string]any{"task_id": id})
			var cur protocol.Task
			_ = json.Unmarshal([]byte(stJSON), &cur)
			if cur.State != protocol.TaskStateMerged {
				return false
			}
		}
		return true
	})
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("condition not met within %v", timeout)
}
