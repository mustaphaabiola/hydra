package hub

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/mustaphaabiola/hydra/internal/protocol"
	"github.com/mustaphaabiola/hydra/internal/store"
)

func TestV3AllEightCapabilities(t *testing.T) {
	st, err := store.Open(t.TempDir() + "/hub.db")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	gh := &fakeV2GitHub{
		fakeGitHub:  fakeGitHub{ciState: "success"},
		headSHA:     "sha-v1",
		mergeSHA:    "merge-1",
		deployState: "success",
	}
	srv := NewServer(st, Config{AuthToken: "tok", DefaultRepo: "org/app", GitHub: gh})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Register two workers (codex & claude).
	for _, w := range []protocol.RegisterWorkerRequest{
		{WorkerID: "w-codex", Hostname: "mac-a", SupportedCLIs: []string{"codex"}, Tags: []string{"codex", "dev"}},
		{WorkerID: "w-claude", Hostname: "mac-b", SupportedCLIs: []string{"claude"}, Tags: []string{"claude", "dev"}},
	} {
		r := doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/workers/register", w)
		r.Body.Close()
		if r.StatusCode != http.StatusOK {
			t.Fatalf("register %s: %d", w.WorkerID, r.StatusCode)
		}
	}

	// --- Priority 1: Reliable failure detection, checkpoints, and bounded auto-retry ---
	r := doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/tasks", protocol.DispatchTaskRequest{
		Title:        "Checkpoint task",
		Prompt:       "Implement feature X",
		RequiredTags: []string{"dev"},
		MaxRetries:   1,
		Pipeline: []protocol.PipelineStage{
			{Kind: protocol.StageImplement, RequiredTags: []string{"dev"}},
			{Kind: protocol.StageReview, RequiredTags: []string{"dev"}},
		},
	})
	var task protocol.Task
	_ = json.NewDecoder(r.Body).Decode(&task)
	r.Body.Close()

	// w-codex claims and suffers a transient stall with a checkpoint commit -> should auto-requeue (retry 1/1).
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/tasks/claim", protocol.ClaimTaskRequest{WorkerID: "w-codex"})
	r.Body.Close()
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/tasks/"+task.ID+"/signal", protocol.WorkerSignalRequest{
		WorkerID:         "w-codex",
		Provider:         "codex",
		Signal:           protocol.SignalWorking,
		Branch:           "agent/w-codex/" + task.ID,
		CommitSHA:        "cp-stall-1",
		CheckpointReason: "stall",
		ChangedFiles:     []string{"internal/feature.go"},
		Transient:        true,
		Failed:           true,
		Message:          "driver stalled after 5m",
	})
	var afterStall protocol.Task
	_ = json.NewDecoder(r.Body).Decode(&afterStall)
	r.Body.Close()
	if afterStall.State != protocol.TaskStateQueued || afterStall.RetryCount != 1 || afterStall.LastCheckpointSHA != "cp-stall-1" {
		t.Fatalf("expected auto-requeue with checkpoint cp-stall-1, got state=%s retry=%d cp=%q", afterStall.State, afterStall.RetryCount, afterStall.LastCheckpointSHA)
	}

	// Verify checkpoint is persisted via GET /checkpoints.
	r = doReq(t, ts.URL, "tok", http.MethodGet, "/api/v1/tasks/"+task.ID+"/checkpoints", nil)
	var cpResp struct {
		Checkpoints []protocol.TaskCheckpoint `json:"checkpoints"`
	}
	_ = json.NewDecoder(r.Body).Decode(&cpResp)
	r.Body.Close()
	if len(cpResp.Checkpoints) != 1 || cpResp.Checkpoints[0].CommitSHA != "cp-stall-1" || cpResp.Checkpoints[0].Reason != "stall" {
		t.Fatalf("expected 1 stall checkpoint, got %+v", cpResp.Checkpoints)
	}

	// --- Priority 2: Strict review, CI and merge guarantees ---
	// w-codex re-claims and submits implementation commit "sha-v1" with token usage.
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/tasks/claim", protocol.ClaimTaskRequest{WorkerID: "w-codex"})
	r.Body.Close()
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/tasks/"+task.ID+"/signal", protocol.WorkerSignalRequest{
		WorkerID:     "w-codex",
		Provider:     "codex",
		Signal:       protocol.SignalSubmitted,
		Branch:       "agent/w-codex/" + task.ID,
		CommitSHA:    "sha-v1",
		ChangedFiles: []string{"internal/feature.go"},
		InputTokens:  10000,
		OutputTokens: 2500,
		CostUSD:      0.04,
		Message:      "feature X implemented",
	})
	r.Body.Close()
	srv.Tick(context.Background()) // CI green -> advances to REVIEW stage.

	// Attempt to merge BEFORE review approval -> MUST fail with 409!
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/tasks/"+task.ID+"/approve-merge", protocol.ApproveMergeRequest{})
	r.Body.Close()
	if r.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 when merging unreviewed task, got %d", r.StatusCode)
	}

	// Self-review prevention: w-codex (implementer) MUST NOT be able to claim the REVIEW stage!
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/tasks/claim", protocol.ClaimTaskRequest{WorkerID: "w-codex"})
	var selfClaim protocol.ClaimTaskResponse
	_ = json.NewDecoder(r.Body).Decode(&selfClaim)
	r.Body.Close()
	if selfClaim.Task != nil {
		t.Fatalf("self-review prevention failed: implementer w-codex claimed its own review task %s", selfClaim.Task.ID)
	}

	// Independent reviewer w-claude claims REVIEW and approves "sha-v1".
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/tasks/claim", protocol.ClaimTaskRequest{WorkerID: "w-claude"})
	var revClaim protocol.ClaimTaskResponse
	_ = json.NewDecoder(r.Body).Decode(&revClaim)
	r.Body.Close()
	if revClaim.Task == nil || revClaim.Task.ID != task.ID {
		t.Fatalf("expected independent reviewer w-claude to claim review, got %+v", revClaim.Task)
	}
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/tasks/"+task.ID+"/signal", protocol.WorkerSignalRequest{
		WorkerID: "w-claude",
		Provider: "claude",
		Signal:   protocol.SignalSubmitted,
		Review:   &protocol.ReviewResult{Verdict: protocol.VerdictApproved, Summary: "LGTM"},
	})
	r.Body.Close()

	// Now merge succeeds because exact SHA "sha-v1" was independently reviewed & CI is green!
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/tasks/"+task.ID+"/approve-merge", protocol.ApproveMergeRequest{})
	r.Body.Close()
	if r.StatusCode != http.StatusOK {
		t.Fatalf("expected merge to succeed after independent review, got %d", r.StatusCode)
	}

	// --- Priority 3: Provider-independent conversation handoff ---
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/tasks", protocol.DispatchTaskRequest{
		Title:        "Handoff task",
		Prompt:       "Refactor auth",
		RequiredTags: []string{"codex"},
	})
	var hTask protocol.Task
	_ = json.NewDecoder(r.Body).Decode(&hTask)
	r.Body.Close()

	// Regular steer must be captured in transcript.
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/tasks/"+hTask.ID+"/steer", protocol.SteerTaskRequest{
		Sender:  "commander",
		Message: "Keep backward compatibility with v1 tokens",
	})
	r.Body.Close()

	// Execute provider handoff from codex -> claude.
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/tasks/"+hTask.ID+"/handoff-provider", protocol.HandoffTaskRequest{
		TargetTags:   []string{"claude"},
		TargetModel:  "claude-sonnet-4",
		Note:         "Codex hit context limit; finish middleware tests",
		FromProvider: "codex",
	})
	var hoResp struct {
		Task    protocol.Task          `json:"task"`
		Handoff protocol.HandoffPacket `json:"handoff"`
	}
	if err := json.NewDecoder(r.Body).Decode(&hoResp); err != nil {
		t.Fatalf("decode handoff resp (status=%d): %v", r.StatusCode, err)
	}
	r.Body.Close()
	if r.StatusCode != http.StatusOK || len(hoResp.Handoff.Transcript) < 3 || hoResp.Task.Model != "claude-sonnet-4" {
		t.Fatalf("provider handoff failed: status=%d taskID=%q transcript=%d model=%q", r.StatusCode, hTask.ID, len(hoResp.Handoff.Transcript), hoResp.Task.Model)
	}

	// --- Priority 4: Direct worker-to-worker communication with reply threading & topic filter ---
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/vibe/messages", protocol.SendPeerMessageRequest{
		From:  "w-codex",
		To:    "w-claude",
		Topic: "api-contract",
		Body:  "Changed /v1/auth response shape",
	})
	var pm1 struct {
		Message protocol.PeerMessage `json:"message"`
	}
	_ = json.NewDecoder(r.Body).Decode(&pm1)
	r.Body.Close()

	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/vibe/messages", protocol.SendPeerMessageRequest{
		From:      "w-claude",
		To:        "w-codex",
		Topic:     "api-contract",
		ReplyToID: pm1.Message.ID,
		Body:      "Ack, updating client parser",
	})
	r.Body.Close()

	r = doReq(t, ts.URL, "tok", http.MethodGet, "/api/v1/vibe/messages?topic=api-contract", nil)
	var pmList struct {
		Messages []protocol.PeerMessage `json:"messages"`
	}
	_ = json.NewDecoder(r.Body).Decode(&pmList)
	r.Body.Close()
	if len(pmList.Messages) != 2 || pmList.Messages[0].ReplyToID != pm1.Message.ID {
		t.Fatalf("expected 2 threaded api-contract messages, got %+v", pmList.Messages)
	}

	// --- Priority 5: File reservations (glob) & active collision detection ---
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/vibe/reservations", protocol.ReserveFilesRequest{
		WorkerID: "w-claude",
		TaskID:   hTask.ID,
		Paths:    []string{"internal/auth/*.go"},
	})
	r.Body.Close()
	if r.StatusCode != http.StatusOK {
		t.Fatalf("glob reservation failed: %d", r.StatusCode)
	}
	// Overlapping concrete file must 409.
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/vibe/reservations", protocol.ReserveFilesRequest{
		WorkerID: "w-codex",
		TaskID:   "other-task",
		Paths:    []string{"internal/auth/jwt.go"},
	})
	r.Body.Close()
	if r.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 on glob reservation overlap, got %d", r.StatusCode)
	}

	// Another active task modifies internal/auth/jwt.go -> collision detector must flag reservation_overlap!
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/tasks", protocol.DispatchTaskRequest{
		Title:        "Colliding task",
		Prompt:       "Touch jwt.go",
		RequiredTags: []string{"codex"},
	})
	var cTask protocol.Task
	_ = json.NewDecoder(r.Body).Decode(&cTask)
	r.Body.Close()
	files := []string{"internal/auth/jwt.go"}
	_, _ = st.UpdateTaskFields(context.Background(), cTask.ID, store.TaskUpdate{ChangedFiles: &files})

	r = doReq(t, ts.URL, "tok", http.MethodGet, "/api/v1/vibe/collisions", nil)
	var colResp struct {
		Collisions []protocol.FileCollision `json:"collisions"`
	}
	_ = json.NewDecoder(r.Body).Decode(&colResp)
	r.Body.Close()
	if len(colResp.Collisions) == 0 || colResp.Collisions[0].Kind != "reservation_overlap" {
		t.Fatalf("expected reservation_overlap collision, got %+v", colResp.Collisions)
	}

	// --- Priority 6: Shared architectural decisions (ADRs) & searchable memory ---
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/vibe/knowledge", protocol.PutKnowledgeRequest{
		Key:       "adr-001-db",
		Value:     "Use SQLite in WAL mode",
		Category:  "decision",
		Status:    "ACCEPTED",
		Tags:      []string{"storage", "backend"},
		Rationale: "Zero external dependencies",
		Author:    "w-claude",
	})
	r.Body.Close()
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/vibe/knowledge", protocol.PutKnowledgeRequest{
		Key:        "adr-002-db",
		Value:      "Use SQLite WAL with single writer pool",
		Category:   "decision",
		Status:     "ACCEPTED",
		Supersedes: "adr-001-db",
		Tags:       []string{"storage"},
		Author:     "w-codex",
	})
	r.Body.Close()

	r = doReq(t, ts.URL, "tok", http.MethodGet, "/api/v1/vibe/knowledge?category=decision&status=ACCEPTED&q=writer", nil)
	var kResp struct {
		Knowledge []protocol.KnowledgeEntry `json:"knowledge"`
	}
	_ = json.NewDecoder(r.Body).Decode(&kResp)
	r.Body.Close()
	if len(kResp.Knowledge) != 1 || kResp.Knowledge[0].Key != "adr-002-db" {
		t.Fatalf("expected only adr-002-db after superseding adr-001-db, got %+v", kResp.Knowledge)
	}

	// --- Priority 7: Subscription capacity, token telemetry & intelligent routing ---
	tierMax := "max"
	var maxTok int64 = 500000
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/workers/w-claude/config", protocol.WorkerConfigUpdateRequest{
		SubscriptionTier: &tierMax,
		MaxTokens:        &maxTok,
	})
	r.Body.Close()

	r = doReq(t, ts.URL, "tok", http.MethodGet, "/api/v1/routing/capacity", nil)
	var capResp map[string]any
	_ = json.NewDecoder(r.Body).Decode(&capResp)
	r.Body.Close()
	if r.StatusCode != http.StatusOK {
		t.Fatalf("routing/capacity failed: %d", r.StatusCode)
	}
	glob := capResp["global"].(map[string]any)
	if glob["total_tokens"].(float64) != 12500 {
		t.Fatalf("expected 12500 global tokens recorded, got %v", glob["total_tokens"])
	}

	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/routing/recommend", protocol.RoutingRecommendRequest{
		RequiredTags: []string{"dev"},
		Complexity:   "high",
		Policy:       "highest_capacity",
	})
	var recResp struct {
		Recommendations []protocol.RoutingRecommendation `json:"recommendations"`
	}
	_ = json.NewDecoder(r.Body).Decode(&recResp)
	r.Body.Close()
	if len(recResp.Recommendations) < 2 || recResp.Recommendations[0].WorkerID != "w-claude" {
		t.Fatalf("expected w-claude (tier=max, high capacity) ranked first, got %+v", recResp.Recommendations)
	}

	// --- Priority 8: Intervention Inbox & Upgraded Dashboard ---
	r = doReq(t, ts.URL, "tok", http.MethodGet, "/api/v1/inbox", nil)
	var inboxResp struct {
		Count int                  `json:"count"`
		Items []protocol.InboxItem `json:"items"`
	}
	_ = json.NewDecoder(r.Body).Decode(&inboxResp)
	r.Body.Close()
	if inboxResp.Count == 0 {
		t.Fatalf("expected intervention inbox to surface file_collision item, got empty")
	}
	foundCollision := false
	for _, it := range inboxResp.Items {
		if it.Category == "file_collision" && it.TaskID == cTask.ID {
			foundCollision = true
		}
	}
	if !foundCollision {
		t.Fatalf("expected file_collision inbox item for %s, got %+v", cTask.ID, inboxResp.Items)
	}

	resp, err := http.Get(ts.URL + "/")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("dashboard GET /: err=%v", err)
	}
	var htmlBuf strings.Builder
	buf := make([]byte, 4096)
	for {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			htmlBuf.Write(buf[:n])
		}
		if err != nil {
			break
		}
	}
	resp.Body.Close()
	if !strings.Contains(htmlBuf.String(), "Intervention Inbox") || !strings.Contains(htmlBuf.String(), "/api/v1/events/stream") {
		t.Fatalf("dashboard missing Intervention Inbox or SSE hook")
	}
}

func TestPerformMergeRejectsPhantomMerge(t *testing.T) {
	st, err := store.Open(t.TempDir() + "/hub.db")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// Hub with no GitHub client configured.
	srv := NewServer(st, Config{AuthToken: "tok"})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	r := doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/tasks", protocol.DispatchTaskRequest{
		Title:  "No PR task",
		Prompt: "do work",
	})
	var task protocol.Task
	_ = json.NewDecoder(r.Body).Decode(&task)
	r.Body.Close()

	// Without force, approve-merge MUST reject with 409 instead of phantom-merging.
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/tasks/"+task.ID+"/approve-merge", protocol.ApproveMergeRequest{})
	r.Body.Close()
	if r.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 on phantom merge without GitHub/PR, got %d", r.StatusCode)
	}
}
