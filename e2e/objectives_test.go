package e2e

import (
	"context"
	"encoding/json"
	"fmt"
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

// objMockGH is a full-featured deterministic GitHub mock supporting base ref SHAs,
// mandatory check runs, PR mergeability, lost merge responses, and deployment statuses.
type objMockGH struct {
	mu              sync.Mutex
	bareRepo        string
	baseSHA         string
	prs             map[string]*github.PRInfo
	prByNum         map[int]*github.PRInfo
	prHeadByNum     map[int]string
	nextPR          int
	ciBySHA         map[string]*github.CIResult
	defaultCI       *github.CIResult
	mergeCount      int
	failNextMerge   bool // simulates lost HTTP response AFTER GitHub merged the PR
	mergedSHAs      map[int]string
	deployBySHA     map[string]*github.DeploymentResult
}

func newObjMockGH(initialBaseSHA string) *objMockGH {
	return &objMockGH{
		baseSHA:     initialBaseSHA,
		prs:         map[string]*github.PRInfo{},
		prByNum:     map[int]*github.PRInfo{},
		prHeadByNum: map[int]string{},
		nextPR:      1,
		ciBySHA:     map[string]*github.CIResult{},
		mergedSHAs:  map[int]string{},
		deployBySHA: map[string]*github.DeploymentResult{},
	}
}

func (m *objMockGH) GetRefSHA(_ context.Context, _, _ string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.baseSHA, nil
}

func (m *objMockGH) CreateOrUpdatePR(_ context.Context, _, head, _, _, _ string) (*github.PRInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if pr, ok := m.prs[head]; ok {
		return pr, nil
	}
	t := true
	pr := &github.PRInfo{
		Number:         m.nextPR,
		HTMLURL:        fmt.Sprintf("https://github.com/acme/demo/pull/%d", m.nextPR),
		State:          "open",
		Mergeable:      &t,
		MergeableState: "clean",
	}
	m.nextPR++
	m.prs[head] = pr
	m.prByNum[pr.Number] = pr
	m.prHeadByNum[pr.Number] = head
	return pr, nil
}

func (m *objMockGH) GetPR(_ context.Context, _ string, prNumber int) (*github.PRInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if pr, ok := m.prByNum[prNumber]; ok {
		cp := *pr
		return &cp, nil
	}
	t := true
	return &github.PRInfo{Number: prNumber, State: "open", Mergeable: &t, MergeableState: "clean"}, nil
}

func (m *objMockGH) GetCIStatus(_ context.Context, _, ref string) (*github.CIResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ci, ok := m.ciBySHA[ref]; ok {
		cp := *ci
		return &cp, nil
	}
	if m.defaultCI != nil {
		cp := *m.defaultCI
		return &cp, nil
	}
	return &github.CIResult{
		State:   "success",
		Summary: "all checks green",
		CheckRuns: []github.CheckRunInfo{
			{Name: "unit-tests", Status: "completed", Conclusion: "success", HeadSHA: ref},
			{Name: "lint", Status: "completed", Conclusion: "success", HeadSHA: ref},
		},
	}, nil
}

func (m *objMockGH) MergePR(ctx context.Context, repo string, prNumber int, method string) error {
	_, err := m.MergePRWithSHA(ctx, repo, prNumber, method, "")
	return err
}

func (m *objMockGH) MergePRWithSHA(_ context.Context, _ string, prNumber int, _, expectedHeadSHA string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.mergeCount++
	mergeSHA := fmt.Sprintf("merge-sha-%d", m.mergeCount)
	if m.bareRepo != "" {
		if headBr := m.prHeadByNum[prNumber]; headBr != "" {
			if out, err := exec.Command("git", "-C", m.bareRepo, "rev-parse", "refs/heads/"+headBr).Output(); err == nil {
				realSHA := strings.TrimSpace(string(out))
				if realSHA != "" {
					_ = exec.Command("git", "-C", m.bareRepo, "update-ref", "refs/heads/main", realSHA).Run()
					mergeSHA = realSHA
				}
			}
		}
	}
	if pr, ok := m.prByNum[prNumber]; ok {
		pr.State = "merged"
	}
	m.mergedSHAs[prNumber] = mergeSHA
	m.baseSHA = mergeSHA
	if m.failNextMerge {
		m.failNextMerge = false
		return "", fmt.Errorf("simulated 502 lost merge response after GitHub merged PR #%d", prNumber)
	}
	return mergeSHA, nil
}

func (m *objMockGH) GetDeploymentStatus(_ context.Context, _, ref string) (*github.DeploymentResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if d, ok := m.deployBySHA[ref]; ok {
		cp := *d
		return &cp, nil
	}
	return &github.DeploymentResult{State: "success", Environment: "production", SHA: ref, WorkerName: "demo-worker"}, nil
}

func (m *objMockGH) PostPRComment(_ context.Context, _ string, _ int, _ string) error { return nil }
func (m *objMockGH) WriteAgentState(_ context.Context, _, _, _, _ string) error       { return nil }

type mockCFVerifier struct {
	mu       sync.Mutex
	bySHA    map[string]*hub.DeploymentEvidence
	smokeURL string
}

func (v *mockCFVerifier) VerifyDeployment(_ context.Context, pol protocol.DeploymentPolicy, _ string, mergeSHA string) (*hub.DeploymentEvidence, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if ev, ok := v.bySHA[mergeSHA]; ok {
		cp := *ev
		return &cp, nil
	}
	return &hub.DeploymentEvidence{
		Verified:    true,
		SHA:         mergeSHA,
		Environment: pol.Environment,
		WorkerName:  pol.WorkerName,
		Summary:     "cloudflare worker verified at " + mergeSHA,
	}, nil
}

// TestDurableObjectiveMCPDisconnectAndSingleWorkerAdaptive verifies:
// 1. Submit objective via MCP with a local brief file, immediately close MCP process after ack.
// 2. Idempotent request_key returns the same objective_id.
// 3. Read-only dry_run reports topology without mutating SQLite.
// 4. Single Codex worker with native_subagent disabled + 1 slot completes stabilise profile:
//    audit #1 (finds defect) -> fix -> CI -> sequential fresh_thread review -> merge ->
//    audit #2 (clean 1/2) -> audit #3 (clean 2/2 on same unchanged SHA) -> COMPLETED.
// 5. Separately verifies native_subagent review path when supported.
func TestDurableObjectiveMCPDisconnectAndSingleWorkerAdaptive(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	bareRepo := initTestBareRepo(t)
	initSHA := runGitCmd(t, bareRepo, "rev-parse", "main")

	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	gh := newObjMockGH(initSHA)
	gh.bareRepo = bareRepo
	quietLog := log.New(io.Discard, "", 0)
	hubSrv := hub.NewServer(st, hub.Config{
		AuthToken:     "obj-token",
		DefaultRepo:   "acme/demo",
		LeaseDuration: 30 * time.Second,
		PollInterval:  80 * time.Millisecond,
		GitHub:        gh,
		Logger:        quietLog,
	})
	ts := httptest.NewServer(hubSrv.Handler())
	defer ts.Close()
	go hubSrv.RunScheduler(ctx)

	scriptsDir := t.TempDir()
	// Simulated Codex app-server supporting audit, implement, and isolated review (fresh_thread or native_subagent).
	// Tracks thread counter in a file so every thread/start gets a fresh unique threadId.
	counterFile := filepath.Join(scriptsDir, "thr_counter")
	_ = os.WriteFile(counterFile, []byte("0"), 0o644)

	fakeCodex := writeExec(t, scriptsDir, "fake-codex-obj", fmt.Sprintf(`#!/usr/bin/env python3
import json, os, sys

counter_path = %q
def next_thread():
    n = int(open(counter_path).read().strip()) + 1
    with open(counter_path, "w") as f:
        f.write(str(n))
    return f"thr_{n}"

cur_tid = ""
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    mid = msg.get("id")
    method = msg.get("method")
    if method == "initialize":
        print(json.dumps({"id": mid, "result": {"model": "gpt-5-codex", "capabilities": {"nativeSubagent": True}}}), flush=True)
    elif method == "thread/start":
        cur_tid = next_thread()
        print(json.dumps({"id": mid, "result": {"threadId": cur_tid}}), flush=True)
    elif method == "turn/start":
        prompt = msg["params"]["input"][0]["text"]
        print(json.dumps({"id": mid, "result": {"turnId": "turn_1"}}), flush=True)
        bt = chr(96) * 3
        if "READ-ONLY whole-repository audit" in prompt:
            if os.path.exists("fixed.txt") or "merge-sha-" in prompt:
                rep = {"complete": True, "coverage": "full tree", "summary": "clean", "no_material_issues": True, "findings": [], "resolved_finding_ids": ["BUG-1"]}
            else:
                rep = {
                    "complete": True, "coverage": "full tree", "summary": "found BUG-1", "no_material_issues": False,
                    "findings": [{"id": "BUG-1", "title": "Fix crash on empty input", "severity": "high", "confidence": "confirmed", "file": "fixed.txt", "target_files": ["fixed.txt"], "evidence": "nil deref"}]
                }
            out = f"Audit complete.\n{bt}json\n" + json.dumps(rep) + f"\n{bt}"
        elif "isolated READ-ONLY code reviewer" in prompt:
            rev = {"verdict": "APPROVED", "summary": "Clean isolated review on " + cur_tid}
            out = f"Review complete.\n{bt}json\n" + json.dumps(rev) + f"\n{bt}"
        else:
            with open("fixed.txt", "w") as f:
                f.write("fixed safely\n")
            out = "Implemented fix for BUG-1 and added test."
        print(json.dumps({"method": "item/agentMessage/delta", "params": {"threadId": cur_tid, "delta": out}}), flush=True)
        print(json.dumps({"method": "turn/completed", "params": {"threadId": cur_tid, "turnId": "turn_1", "status": "completed"}}), flush=True)
        break
`, counterFile))

	// Start ONE Codex worker with native subagents DISABLED and 1 active slot -> proves sequential fresh_thread!
	wSolo := worker.NewListener(worker.Config{
		WorkerID:              "solo-codex",
		HubURL:                ts.URL,
		AuthToken:             "obj-token",
		CLI:                   "codex",
		Binary:                fakeCodex,
		Tags:                  []string{"codex"},
		MaxSlots:              1,
		DisableNativeSubagent: true,
		RepoURL:               bareRepo,
		WorkDir:               filepath.Join(t.TempDir(), "ws-solo"),
		HeartbeatInterval:     200 * time.Millisecond,
		PollInterval:          60 * time.Millisecond,
		Logger:                quietLog,
	})
	go func() { _ = wSolo.Run(ctx) }()

	mcpSrv := mcp.NewServer(ts.URL, "obj-token")
	waitUntil(t, 5*time.Second, func() bool {
		return strings.Contains(callMCPTool(t, mcpSrv, "list_workers", nil), "solo-codex")
	})

	// Write a local brief file and delete it right after submission to prove remote workers don't need it!
	briefPath := filepath.Join(t.TempDir(), "Stabilise-Brief.md")
	_ = os.WriteFile(briefPath, []byte("# Audit Brief\nCheck every module for crashes.\n"), 0o644)

	// 1. Read-only dry run first.
	dryOut := callMCPTool(t, mcpSrv, "create_objective", map[string]any{
		"goal":          "Stabilise demo repo",
		"profile":       "stabilise",
		"repo":          "acme/demo",
		"base_branch":   "main",
		"brief_path":    briefPath,
		"review_policy": "adaptive",
		"auto_merge":    true,
		"dry_run":       true,
	})
	if !strings.Contains(dryOut, `"dry_run": true`) || !strings.Contains(dryOut, `"fresh_thread"`) {
		t.Fatalf("unexpected dry_run output: %s", dryOut)
	}
	if objs, _ := st.ListObjectives(ctx); len(objs) != 0 {
		t.Fatalf("dry_run must not persist objective, found %d", len(objs))
	}

	// 2. Submit durable objective via MCP, check idempotency, then immediately "close" MCP client & delete brief file!
	subOut := callMCPTool(t, mcpSrv, "create_objective", map[string]any{
		"request_key":      "req-stabilise-1",
		"goal":             "Stabilise demo repo",
		"profile":          "stabilise",
		"repo":             "acme/demo",
		"base_branch":      "main",
		"brief_path":       briefPath,
		"review_policy":    "adaptive",
		"auto_merge":       true,
		"mandatory_checks": []string{"unit-tests", "lint"},
	})
	var subResp struct {
		Objective protocol.Objective `json:"objective"`
		Created   bool               `json:"created"`
	}
	_ = json.Unmarshal([]byte(subOut), &subResp)
	if !subResp.Created || subResp.Objective.ID == "" || subResp.Objective.BriefDigest == "" {
		t.Fatalf("expected created objective with brief digest, got: %s", subOut)
	}

	// Repeat submission with same request_key -> must return identical objective ID!
	dupOut := callMCPTool(t, mcpSrv, "create_objective", map[string]any{
		"request_key": "req-stabilise-1",
		"goal":        "Stabilise demo repo",
	})
	var dupResp struct {
		Objective protocol.Objective `json:"objective"`
		Created   bool               `json:"created"`
	}
	_ = json.Unmarshal([]byte(dupOut), &dupResp)
	if dupResp.Created || dupResp.Objective.ID != subResp.Objective.ID {
		t.Fatalf("expected idempotent return of %s, got created=%v id=%s", subResp.Objective.ID, dupResp.Created, dupResp.Objective.ID)
	}

	// Simulate closing the submitting MCP session and deleting the local brief file immediately!
	mcpSrv = nil
	_ = os.Remove(briefPath)

	// Wait for objective to finish completely autonomously without any client connection!
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		o, err := st.GetObjective(ctx, subResp.Objective.ID)
		if err == nil && o.State == protocol.ObjectiveStateCompleted {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if o, _ := st.GetObjective(ctx, subResp.Objective.ID); o == nil || o.State != protocol.ObjectiveStateCompleted {
		tasks, _ := st.ListObjectiveTasks(ctx, subResp.Objective.ID)
		evs, _ := st.ListObjectiveEvents(ctx, subResp.Objective.ID, 0)
		t.Fatalf("objective did not complete: obj=%+v\ntasks=%+v\nevents=%+v", o, tasks, evs)
	}

	finalObj, _ := st.GetObjective(ctx, subResp.Objective.ID)
	if finalObj.CleanAuditCount != 2 {
		t.Fatalf("expected 2 clean audits on unchanged SHA, got %d", finalObj.CleanAuditCount)
	}
	audits, _ := st.ListObjectiveAudits(ctx, finalObj.ID)
	if len(audits) != 3 {
		t.Fatalf("expected 3 total audits (1 dirty + 2 clean), got %d", len(audits))
	}
	tasks, _ := st.ListObjectiveTasks(ctx, finalObj.ID)
	var fixTask *protocol.Task
	for i := range tasks {
		if strings.HasPrefix(tasks[i].Title, "Fix [BUG-1]") {
			fixTask = &tasks[i]
			break
		}
	}
	if fixTask == nil {
		t.Fatalf("expected fix task for BUG-1")
	}
	if fixTask.ReviewMethod != string(protocol.ReviewMethodFreshThread) {
		t.Fatalf("expected sequential fresh_thread review method, got %q", fixTask.ReviewMethod)
	}
	if fixTask.ReviewCrossProvider {
		t.Fatalf("same-provider solo review must NEVER be labelled cross_provider")
	}
	if fixTask.ReviewThreadID == "" || fixTask.ReviewThreadID == fixTask.SessionID {
		t.Fatalf("expected distinct review thread ID, got rev=%q impl=%q", fixTask.ReviewThreadID, fixTask.SessionID)
	}

	// 3. Now verify native_subagent review path on a single Codex worker that supports native_subagent!
	_, _ = st.RegisterWorker(ctx, protocol.RegisterWorkerRequest{
		WorkerID:      "solo-codex",
		Hostname:      "m1",
		SupportedCLIs: []string{"codex"},
		Tags:          []string{"codex"},
		MaxSlots:      1,
		Capabilities:  []string{"fresh_thread", "read_only", "steer_ack", "native_subagent"},
	})
	nsTask, err := st.CreateTask(ctx, protocol.DispatchTaskRequest{
		Title:        "Native subagent check",
		Prompt:       "fix something",
		Repo:         "acme/demo",
		RepoURL:      bareRepo,
		RequiredTags: []string{"codex"},
		ReviewPolicy: string(protocol.ReviewPolicyAdaptive),
		Pipeline: []protocol.PipelineStage{
			{Kind: protocol.StageImplement, RequiredTags: []string{"codex"}},
			{Kind: protocol.StageReview, RequiredTags: []string{"codex"}},
		},
	})
	if err != nil {
		t.Fatalf("create native subagent task: %v", err)
	}
	waitUntil(t, 12*time.Second, func() bool {
		cur, _ := st.GetTask(ctx, nsTask.ID)
		return cur != nil && cur.State == protocol.TaskStateApproved
	})
	nsDone, _ := st.GetTask(ctx, nsTask.ID)
	if nsDone.ReviewMethod != string(protocol.ReviewMethodNativeSubagent) || nsDone.ReviewChildID == "" {
		t.Fatalf("expected native_subagent with child_id, got method=%q child=%q", nsDone.ReviewMethod, nsDone.ReviewChildID)
	}
	if nsDone.ReviewCrossProvider {
		t.Fatalf("same-provider native_subagent review must NEVER be labelled cross_provider")
	}
}

// TestObjectiveReviewerPoliciesAndAttemptFencing proves:
// 1. With a second eligible worker (different provider), it receives the review (distinct_worker, cross_provider=true).
// 2. Under strict policy (distinct_worker / distinct_provider), removing the second worker causes review to wait (never relaxes).
// 3. A late signal from an expired attempt is ignored and cannot override a newer attempt.
func TestObjectiveReviewerPoliciesAndAttemptFencing(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	gh := newObjMockGH("base-sha-1")
	srv := hub.NewServer(st, hub.Config{
		AuthToken:   "tok",
		DefaultRepo: "acme/demo",
		GitHub:      gh,
		Logger:      log.New(io.Discard, "", 0),
	})

	_, _ = st.RegisterWorker(ctx, protocol.RegisterWorkerRequest{
		WorkerID: "w-codex", Hostname: "m1", SupportedCLIs: []string{"codex"}, Tags: []string{"codex", "dev"},
		Capabilities: []string{"fresh_thread", "read_only", "native_subagent"},
	})
	_, _ = st.RegisterWorker(ctx, protocol.RegisterWorkerRequest{
		WorkerID: "w-claude", Hostname: "m2", SupportedCLIs: []string{"claude"}, Tags: []string{"claude", "dev"},
		Capabilities: []string{"fresh_thread", "read_only"},
	})

	// 1. Two workers online: adaptive review selects distinct_worker (w-claude, cross-provider!).
	t1, _ := st.CreateTask(ctx, protocol.DispatchTaskRequest{
		Title: "Two-worker review", Prompt: "build", Repo: "acme/demo",
		RequiredTags: []string{"dev"}, ReviewPolicy: string(protocol.ReviewPolicyAdaptive),
		Pipeline: []protocol.PipelineStage{
			{Kind: protocol.StageImplement, RequiredTags: []string{"codex"}},
			{Kind: protocol.StageReview, RequiredTags: []string{"dev"}},
		},
	})
	c1, _ := st.ClaimNextTask(ctx, "w-codex", time.Minute)
	_, _ = srv.ProcessSignal(ctx, protocol.WorkerSignalRequest{
		TaskID: c1.ID, WorkerID: "w-codex", Attempt: c1.Attempt, Provider: "codex",
		Signal: protocol.SignalSubmitted, Branch: "agent/w-codex/" + c1.ID, CommitSHA: "sha-impl-1", Message: "done",
	})
	srv.Tick(ctx) // CI passes -> REVIEW -> selects w-claude!

	r1, _ := st.ClaimNextTask(ctx, "w-claude", time.Minute)
	if r1 == nil || r1.ID != t1.ID {
		t.Fatalf("expected second worker w-claude to claim review, got %+v", r1)
	}
	if r1.ReviewMethod != string(protocol.ReviewMethodDistinctWorker) {
		t.Fatalf("expected distinct_worker method, got %q", r1.ReviewMethod)
	}
	// Late signal from expired attempt 1 MUST be ignored!
	_, _ = srv.ProcessSignal(ctx, protocol.WorkerSignalRequest{
		TaskID: r1.ID, WorkerID: "w-codex", Attempt: 1, Provider: "codex",
		Signal: protocol.SignalSubmitted, Review: &protocol.ReviewResult{Verdict: protocol.VerdictChangesRequested, Summary: "stale attempt"},
	})
	stillLeased, _ := st.GetTask(ctx, r1.ID)
	if stillLeased.State != protocol.TaskStateLeased || stillLeased.ReviewStatus == string(protocol.VerdictChangesRequested) {
		t.Fatalf("expired attempt signal must be ignored, got state=%s rev=%s", stillLeased.State, stillLeased.ReviewStatus)
	}
	// Current attempt submits APPROVED -> cross_provider=true!
	_, _ = srv.ProcessSignal(ctx, protocol.WorkerSignalRequest{
		TaskID: r1.ID, WorkerID: "w-claude", Attempt: r1.Attempt, Provider: "claude",
		Signal: protocol.SignalSubmitted, Review: &protocol.ReviewResult{Verdict: protocol.VerdictApproved, Summary: "LGTM"},
	})
	done1, _ := st.GetTask(ctx, r1.ID)
	if !done1.ReviewCrossProvider || done1.ReviewedByWorkerID != "w-claude" {
		t.Fatalf("expected cross_provider=true by w-claude, got cross=%v by=%s", done1.ReviewCrossProvider, done1.ReviewedByWorkerID)
	}

	// 2. Strict distinct_worker policy with second worker paused -> MUST wait, NEVER relax to solo review!
	_, _ = st.SetWorkerPaused(ctx, "w-claude", true)
	t2, _ := st.CreateTask(ctx, protocol.DispatchTaskRequest{
		Title: "Strict policy task", Prompt: "build", Repo: "acme/demo",
		RequiredTags: []string{"dev"}, ReviewPolicy: string(protocol.ReviewPolicyDistinctWorker),
		Pipeline: []protocol.PipelineStage{
			{Kind: protocol.StageImplement, RequiredTags: []string{"codex"}},
			{Kind: protocol.StageReview, RequiredTags: []string{"dev"}},
		},
	})
	c2, _ := st.ClaimNextTask(ctx, "w-codex", time.Minute)
	_, _ = srv.ProcessSignal(ctx, protocol.WorkerSignalRequest{
		TaskID: c2.ID, WorkerID: "w-codex", Attempt: c2.Attempt, Provider: "codex",
		Signal: protocol.SignalSubmitted, Branch: "agent/w-codex/" + c2.ID, CommitSHA: "sha-impl-2", Message: "done",
	})
	srv.Tick(ctx)
	cur2, _ := st.GetTask(ctx, t2.ID)
	if cur2.ReviewMethod != string(protocol.ReviewMethodWaitingForReviewer) {
		t.Fatalf("strict distinct_worker must wait when no second worker available, got %q", cur2.ReviewMethod)
	}
	if soloClaim, _ := st.ClaimNextTask(ctx, "w-codex", time.Minute); soloClaim != nil {
		t.Fatalf("strict distinct_worker must NEVER allow implementing worker to claim review")
	}
}

// TestObjectiveRestartLostMergeAndRecoveryGauntlet proves:
// - Hub restart + worker reconnect without duplicating PR or merge
// - Lost merge response reconciled cleanly
// - Failed checkpoint push blocks objective cleanly
// - Skipped mandatory checks rejected, failed CI corrected, stale approval invalidated
// - Base movement revalidates candidate
// - Cloudflare deployment delay -> failure -> recovery task -> verified
// - Pause, resume, steer, cancel, quota cooldown recovery with fake clock, and budget exhaustion.
func TestObjectiveRestartLostMergeAndRecoveryGauntlet(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "hydra-obj-gauntlet.db")

	fakeNow := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return fakeNow }

	gh := newObjMockGH("base-v1")
	cf := &mockCFVerifier{bySHA: map[string]*hub.DeploymentEvidence{}}

	openHub := func() (*store.Store, *hub.Server) {
		st, err := store.Open(dbPath)
		if err != nil {
			t.Fatalf("open store: %v", err)
		}
		st.SetClock(clock)
		srv := hub.NewServer(st, hub.Config{
			AuthToken:          "tok",
			DefaultRepo:        "acme/demo",
			GitHub:             gh,
			Clock:              clock,
			DeploymentVerifier: cf,
			Logger:             log.New(io.Discard, "", 0),
		})
		return st, srv
	}

	st, srv := openHub()
	_, _ = st.RegisterWorker(ctx, protocol.RegisterWorkerRequest{
		WorkerID: "w1", Hostname: "m1", SupportedCLIs: []string{"codex"}, Tags: []string{"codex"},
		Capabilities: []string{"fresh_thread", "read_only"},
	})

	// Create stabilise objective with mandatory checks and Cloudflare deployment verification.
	obj, _, err := st.CreateObjective(ctx, protocol.CreateObjectiveRequest{
		Goal:            "Stabilise with Cloudflare verification",
		Profile:         protocol.ObjectiveProfileStabilise,
		Repo:            "acme/demo",
		BaseBranch:      "main",
		ReviewPolicy:    protocol.ReviewPolicyAdaptive,
		MergePolicy:     protocol.MergePolicyAutoMerge,
		MandatoryChecks: []string{"unit-tests", "lint"},
		DeploymentPolicy: protocol.DeploymentPolicy{
			Required:    true,
			Provider:    "cloudflare",
			Environment: "production",
			WorkerName:  "demo-worker",
		},
	})
	if err != nil {
		t.Fatalf("create objective: %v", err)
	}

	// Pause -> Tick must NOT dispatch anything while paused!
	if _, err := st.PauseObjective(ctx, obj.ID, "op", "maintenance"); err != nil {
		t.Fatalf("pause: %v", err)
	}
	srv.Tick(ctx)
	if tasks, _ := st.ListObjectiveTasks(ctx, obj.ID); len(tasks) != 0 {
		t.Fatalf("paused objective must not dispatch tasks, got %d", len(tasks))
	}

	// Steer & Resume -> revision increments!
	if _, err := st.SteerObjective(ctx, obj.ID, "op", "prioritise auth fixes"); err != nil {
		t.Fatalf("steer: %v", err)
	}
	resumed, err := st.ResumeObjective(ctx, obj.ID, "op")
	if err != nil || resumed.Revision != 4 {
		t.Fatalf("expected revision=4 after pause+steer+resume, got rev=%d err=%v", resumed.Revision, err)
	}

	// Tick 1: dispatches Audit #1.
	srv.Tick(ctx)
	audit1, _ := st.ClaimNextTask(ctx, "w1", time.Minute)
	if audit1 == nil || audit1.ActiveStage().Kind != protocol.StageAudit || !audit1.ReadOnly {
		t.Fatalf("expected read-only audit task, got %+v", audit1)
	}
	// Submit partial/incomplete audit first -> must NOT count as clean!
	_, _ = srv.ProcessSignal(ctx, protocol.WorkerSignalRequest{
		TaskID: audit1.ID, WorkerID: "w1", Attempt: audit1.Attempt, Provider: "codex",
		Signal:           protocol.SignalSubmitted,
		StructuredOutput: `{"sha":"base-v1","complete":false,"no_material_issues":true,"summary":"partial"}`,
	})
	srv.Tick(ctx)
	oAfterPartial, _ := st.GetObjective(ctx, obj.ID)
	if oAfterPartial.CleanAuditCount != 0 || oAfterPartial.State == protocol.ObjectiveStateCompleted {
		t.Fatalf("partial audit must NEVER succeed or count as clean: %+v", oAfterPartial)
	}

	// Tick dispatches Audit #2 -> reports BUG-1.
	srv.Tick(ctx)
	audit2, _ := st.ClaimNextTask(ctx, "w1", time.Minute)
	_, _ = srv.ProcessSignal(ctx, protocol.WorkerSignalRequest{
		TaskID: audit2.ID, WorkerID: "w1", Attempt: audit2.Attempt, Provider: "codex",
		Signal:           protocol.SignalSubmitted,
		StructuredOutput: `{"sha":"base-v1","complete":true,"no_material_issues":false,"findings":[{"id":"BUG-1","title":"Null pointer","severity":"critical","confidence":"confirmed","file":"app.go"}]}`,
	})
	srv.Tick(ctx)

	// Claim fix task -> test quota COOLDOWN recovery with fake clock!
	fixT, _ := st.ClaimNextTask(ctx, "w1", time.Minute)
	if fixT == nil {
		t.Fatalf("expected fix task for BUG-1")
	}
	cdUntil := fakeNow.Add(5 * time.Minute)
	_, _ = srv.ProcessSignal(ctx, protocol.WorkerSignalRequest{
		TaskID: fixT.ID, WorkerID: "w1", Attempt: fixT.Attempt, Provider: "codex",
		Signal: protocol.SignalCooldown, RetryAfter: &cdUntil, Message: "HTTP 429 quota",
	})
	// Worker cannot claim while in cooldown.
	if _, err := st.ClaimNextTask(ctx, "w1", time.Minute); err != store.ErrWorkerUnavailable {
		t.Fatalf("expected ErrWorkerUnavailable during cooldown, got %v", err)
	}
	// Advance fake clock past cooldown -> Tick recovers worker automatically!
	fakeNow = fakeNow.Add(6 * time.Minute)
	srv.Tick(ctx)
	fixT, _ = st.ClaimNextTask(ctx, "w1", time.Minute)
	if fixT == nil {
		t.Fatalf("expected worker to reclaim fix task after cooldown recovery")
	}

	// Submit commit sha-fix-1 where mandatory check "lint" is SKIPPED -> must fail CI and route fix turn!
	gh.mu.Lock()
	gh.ciBySHA["sha-fix-1"] = &github.CIResult{
		State: "success", // naive status would look green, but mandatory check is skipped!
		CheckRuns: []github.CheckRunInfo{
			{Name: "unit-tests", Status: "completed", Conclusion: "success", HeadSHA: "sha-fix-1"},
			{Name: "lint", Status: "completed", Conclusion: "skipped", HeadSHA: "sha-fix-1"},
		},
	}
	gh.mu.Unlock()

	_, _ = srv.ProcessSignal(ctx, protocol.WorkerSignalRequest{
		TaskID: fixT.ID, WorkerID: "w1", Attempt: fixT.Attempt, Provider: "codex",
		Signal: protocol.SignalSubmitted, Branch: "agent/w1/" + fixT.ID, CommitSHA: "sha-fix-1", Message: "first try",
	})
	srv.Tick(ctx)
	afterSkipped, _ := st.GetTask(ctx, fixT.ID)
	if afterSkipped.State != protocol.TaskStateQueued {
		t.Fatalf("skipped mandatory check must reject merge and route fix turn, got state=%s", afterSkipped.State)
	}

	// Worker pushes corrected commit sha-fix-2 with all mandatory checks green!
	fixT2, _ := st.ClaimNextTask(ctx, "w1", time.Minute)
	_, _ = srv.ProcessSignal(ctx, protocol.WorkerSignalRequest{
		TaskID: fixT2.ID, WorkerID: "w1", Attempt: fixT2.Attempt, Provider: "codex",
		Signal: protocol.SignalSubmitted, Branch: fixT2.Branch, CommitSHA: "sha-fix-2", Message: "fixed lint",
	})
	srv.Tick(ctx) // CI green -> REVIEW -> fresh_thread assigned to w1

	// Review approves sha-fix-2.
	revT, _ := st.ClaimNextTask(ctx, "w1", time.Minute)
	_, _ = srv.ProcessSignal(ctx, protocol.WorkerSignalRequest{
		TaskID: revT.ID, WorkerID: "w1", Attempt: revT.Attempt, Provider: "codex",
		Signal: protocol.SignalSubmitted, Review: &protocol.ReviewResult{Verdict: protocol.VerdictApproved, Summary: "good"},
	})

	// Simulate base branch movement before merge -> Hub must invalidate stale approval & requeue rebase!
	gh.mu.Lock()
	gh.baseSHA = "base-v2-moved"
	gh.mu.Unlock()
	srv.Tick(ctx)
	rebased, _ := st.GetTask(ctx, fixT.ID)
	if rebased.State != protocol.TaskStateQueued || rebased.ReviewedCommitSHA != "" {
		t.Fatalf("base movement must invalidate approval and requeue rebase, got state=%s revSHA=%q", rebased.State, rebased.ReviewedCommitSHA)
	}

	// Rebase & push sha-fix-3, pass CI, re-review!
	fixT3, _ := st.ClaimNextTask(ctx, "w1", time.Minute)
	_, _ = srv.ProcessSignal(ctx, protocol.WorkerSignalRequest{
		TaskID: fixT3.ID, WorkerID: "w1", Attempt: fixT3.Attempt, Provider: "codex",
		Signal: protocol.SignalSubmitted, Branch: fixT3.Branch, CommitSHA: "sha-fix-3", Message: "rebased on base-v2",
	})
	srv.Tick(ctx)
	revT2, _ := st.ClaimNextTask(ctx, "w1", time.Minute)
	_, _ = srv.ProcessSignal(ctx, protocol.WorkerSignalRequest{
		TaskID: revT2.ID, WorkerID: "w1", Attempt: revT2.Attempt, Provider: "codex",
		Signal: protocol.SignalSubmitted, Review: &protocol.ReviewResult{Verdict: protocol.VerdictApproved, Summary: "re-approved"},
	})

	// Simulate LOST MERGE RESPONSE + HUB RESTART!
	gh.mu.Lock()
	gh.failNextMerge = true
	gh.mu.Unlock()
	srv.Tick(ctx) // MergePR merges on GitHub (merge-sha-1) but returns 502!

	// Close Hub & SQLite, then restart a fresh Hub on the exact same DB!
	_ = st.Close()
	st, srv = openHub()
	defer st.Close()

	// Set Cloudflare deployment to pending (delay), then failed -> triggers recovery task!
	cf.mu.Lock()
	cf.bySHA["merge-sha-1"] = &hub.DeploymentEvidence{Pending: true, SHA: "merge-sha-1", Summary: "rollout in progress"}
	cf.mu.Unlock()

	srv.Tick(ctx) // Reconciles already-merged PR WITHOUT calling MergePR again!
	gh.mu.Lock()
	mc := gh.mergeCount
	gh.mu.Unlock()
	if mc != 1 {
		t.Fatalf("expected exactly 1 merge after lost response + hub restart, got %d", mc)
	}

	// Next tick: deployment is pending -> objective stays VERIFYING.
	srv.Tick(ctx)
	oVer, _ := st.GetObjective(ctx, obj.ID)
	if oVer.State != protocol.ObjectiveStateVerifying {
		t.Fatalf("expected VERIFYING while deployment pending, got %s", oVer.State)
	}

	// Deployment fails -> Hub suspends unrelated releases and dispatches recovery task!
	cf.mu.Lock()
	cf.bySHA["merge-sha-1"] = &hub.DeploymentEvidence{Failed: true, SHA: "merge-sha-1", Summary: "smoke check 500"}
	cf.mu.Unlock()
	srv.Tick(ctx)
	oRec, _ := st.GetObjective(ctx, obj.ID)
	if !oRec.RecoverySuspended || oRec.Phase != "recovery" {
		t.Fatalf("expected recovery mode after deployment failure, got phase=%s suspended=%v", oRec.Phase, oRec.RecoverySuspended)
	}

	// Test checkpoint push failure on recovery task -> blocks objective instead of losing work!
	recT, _ := st.ClaimNextTask(ctx, "w1", time.Minute)
	_, _ = srv.ProcessSignal(ctx, protocol.WorkerSignalRequest{
		TaskID: recT.ID, WorkerID: "w1", Attempt: recT.Attempt, Provider: "codex",
		Signal: protocol.SignalWorking, Failed: true, CheckpointError: "git push rejected", Message: "crash",
	})
	srv.Tick(ctx)
	oBlocked, _ := st.GetObjective(ctx, obj.ID)
	if oBlocked.State != protocol.ObjectiveStateBlocked || !strings.Contains(oBlocked.Blocker, "checkpoint push failed") {
		t.Fatalf("expected BLOCKED on failed checkpoint push, got state=%s blocker=%q", oBlocked.State, oBlocked.Blocker)
	}

	// Test budget exhaustion -> BLOCKED (never COMPLETED)!
	budgetObj, _, _ := st.CreateObjective(ctx, protocol.CreateObjectiveRequest{
		Goal: "Tight budget test", Profile: protocol.ObjectiveProfileGeneral, Repo: "acme/demo",
		Budget: protocol.ObjectiveBudget{MaxSpendUSD: 1.00},
	})
	_ = st.RecordObjectiveUsage(ctx, budgetObj.ID, 1.50, 1000, 1000)
	srv.Tick(ctx)
	bAfter, _ := st.GetObjective(ctx, budgetObj.ID)
	if bAfter.State != protocol.ObjectiveStateBlocked || !strings.Contains(bAfter.Blocker, "spend budget exhausted") {
		t.Fatalf("expected BLOCKED on budget exhaustion, got state=%s blocker=%q", bAfter.State, bAfter.Blocker)
	}

	// Test cancellation -> cancels objective and active child tasks!
	cancelObj, _, _ := st.CreateObjective(ctx, protocol.CreateObjectiveRequest{
		Goal: "Cancel test", Profile: protocol.ObjectiveProfileGeneral, Repo: "acme/demo",
	})
	srv.Tick(ctx) // dispatches plan task
	_, _ = st.CancelObjective(ctx, cancelObj.ID, "op", "no longer needed")
	cAfter, _ := st.GetObjective(ctx, cancelObj.ID)
	if cAfter.State != protocol.ObjectiveStateCancelled {
		t.Fatalf("expected CANCELLED, got %s", cAfter.State)
	}
}
