package hub

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/mustaphaabiola/hydra/internal/github"
	"github.com/mustaphaabiola/hydra/internal/protocol"
	"github.com/mustaphaabiola/hydra/internal/store"
)

type fakeV2GitHub struct {
	fakeGitHub
	headSHA      string
	mergeSHA     string
	deployState  string
	mergedWithSH string
}

func (f *fakeV2GitHub) GetPR(_ context.Context, _ string, prNumber int) (*github.PRInfo, error) {
	tr := true
	return &github.PRInfo{Number: prNumber, Mergeable: &tr, MergeableState: "clean", HeadSHA: f.headSHA}, nil
}

func (f *fakeV2GitHub) MergePRWithSHA(_ context.Context, _ string, _ int, _ string, expectedHeadSHA string) (string, error) {
	f.merged = true
	f.mergedWithSH = expectedHeadSHA
	return f.mergeSHA, nil
}

func (f *fakeV2GitHub) GetDeploymentStatus(_ context.Context, _, _ string) (*github.DeploymentResult, error) {
	return &github.DeploymentResult{State: f.deployState, Environment: "production", Description: "deploy check"}, nil
}

func TestV2FallbackTranscriptSpendReservationsAndWorkflows(t *testing.T) {
	st, err := store.Open(t.TempDir() + "/hub.db")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	gh := &fakeV2GitHub{
		fakeGitHub:  fakeGitHub{ciState: "success"},
		headSHA:     "aaa111",
		mergeSHA:    "mmm999",
		deployState: "failure",
	}
	srv := NewServer(st, Config{AuthToken: "tok", DefaultRepo: "org/app", GitHub: gh})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. Dashboard serves HTML at GET /.
	resp, err := http.Get(ts.URL + "/")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("dashboard GET /: err=%v status=%v", err, resp)
	}
	resp.Body.Close()

	// 2. Register claude & agy workers (auto-announces presence into .vibe peer feed).
	for _, w := range []protocol.RegisterWorkerRequest{
		{WorkerID: "prime-claude", Hostname: "prime", SupportedCLIs: []string{"claude"}, Tags: []string{"claude", "prime"}},
		{WorkerID: "prime-agy", Hostname: "prime", SupportedCLIs: []string{"agy"}, Tags: []string{"agy", "prime"}},
	} {
		r := doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/workers/register", w)
		r.Body.Close()
		if r.StatusCode != http.StatusOK {
			t.Fatalf("register %s: %d", w.WorkerID, r.StatusCode)
		}
	}

	// Verify presence message + ACK consumption.
	r := doReq(t, ts.URL, "tok", http.MethodGet, "/api/v1/vibe/messages?unconsumed=1", nil)
	var msgList struct {
		Messages []protocol.PeerMessage `json:"messages"`
	}
	_ = json.NewDecoder(r.Body).Decode(&msgList)
	r.Body.Close()
	if len(msgList.Messages) < 2 || !strings.Contains(msgList.Messages[0].Body, "hi im here") {
		t.Fatalf("expected presence messages, got %+v", msgList.Messages)
	}
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/vibe/messages/1/ack", protocol.AckPeerMessageRequest{Consumer: "prime-agy"})
	r.Body.Close()
	if r.StatusCode != http.StatusOK {
		t.Fatalf("ack peer msg: %d", r.StatusCode)
	}

	// 3. Configure fallback_order, spending limit, and live worker model/profile.
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/config", map[string]any{
		"fallback_order": []string{"claude", "agy", "codex"},
		"max_spend_usd":  5.0,
	})
	r.Body.Close()
	if r.StatusCode != http.StatusOK {
		t.Fatalf("set config: %d", r.StatusCode)
	}

	newModel := "gemini-4-neon-high"
	newProfile := "backend-lead"
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/workers/prime-agy/config", protocol.WorkerConfigUpdateRequest{
		Model:   &newModel,
		Profile: &newProfile,
	})
	var updatedW protocol.Worker
	_ = json.NewDecoder(r.Body).Decode(&updatedW)
	r.Body.Close()
	if updatedW.Model != newModel || updatedW.Profile != newProfile {
		t.Fatalf("live worker config update failed: %+v", updatedW)
	}

	// 4. Dispatch task to claude -> claude hits quota COOLDOWN -> automatic fallback to agy with transferred transcript!
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/tasks", protocol.DispatchTaskRequest{
		Title:        "Build auth",
		Prompt:       "Implement OAuth flow",
		RequiredTags: []string{"claude", "prime"},
	})
	var task protocol.Task
	_ = json.NewDecoder(r.Body).Decode(&task)
	r.Body.Close()

	// File reservation conflict check.
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/vibe/reservations", protocol.ReserveFilesRequest{
		WorkerID: "prime-claude", TaskID: task.ID, Paths: []string{"internal/auth"},
	})
	r.Body.Close()
	if r.StatusCode != http.StatusOK {
		t.Fatalf("reserve files: %d", r.StatusCode)
	}
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/vibe/reservations", protocol.ReserveFilesRequest{
		WorkerID: "prime-agy", TaskID: "other-task", Paths: []string{"internal/auth/oauth.go"},
	})
	r.Body.Close()
	if r.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 conflict on overlapping file reservation, got %d", r.StatusCode)
	}

	// prime-claude claims and hits COOLDOWN.
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/tasks/claim", protocol.ClaimTaskRequest{WorkerID: "prime-claude"})
	r.Body.Close()
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/tasks/"+task.ID+"/signal", protocol.WorkerSignalRequest{
		WorkerID: "prime-claude",
		Provider: "claude",
		Signal:   protocol.SignalCooldown,
		Message:  "out of quota",
	})
	r.Body.Close()

	// prime-agy should now claim the same task with transferred transcript + live model!
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/tasks/claim", protocol.ClaimTaskRequest{WorkerID: "prime-agy"})
	var claim protocol.ClaimTaskResponse
	_ = json.NewDecoder(r.Body).Decode(&claim)
	r.Body.Close()
	if claim.Task == nil || claim.Task.ID != task.ID {
		t.Fatalf("expected prime-agy to claim fallback task %s, got %+v", task.ID, claim.Task)
	}
	if claim.Model != newModel {
		t.Fatalf("expected claimed model %q, got %q", newModel, claim.Model)
	}
	if len(claim.Transcript) < 2 {
		t.Fatalf("expected transferred transcript entries, got %+v", claim.Transcript)
	}

	// 5. Exact-commit SHA verification before merge + deployment health workflow trigger.
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/workflows", protocol.WorkflowRule{
		Name:           "deploy-alert",
		EventType:      "DEPLOYMENT_FAILED",
		TargetWorker:   "prime-agy",
		Action:         "send_message",
		PromptTemplate: "Deploy failed for {{task_id}} on {{sha}}",
	})
	r.Body.Close()

	// Submit commit "bbb222" while PR head is "aaa111" -> merge MUST fail exact SHA verification!
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/tasks/"+task.ID+"/signal", protocol.WorkerSignalRequest{
		WorkerID:  "prime-agy",
		Provider:  "agy",
		Signal:    protocol.SignalSubmitted,
		Branch:    "agent/prime-agy/" + task.ID,
		CommitSHA: "bbb222",
		CostUSD:   6.0, // Also exceeds global $5.00 budget!
		Message:   "implemented auth",
	})
	r.Body.Close()
	srv.Tick(context.Background())

	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/tasks/"+task.ID+"/approve-merge", protocol.ApproveMergeRequest{})
	r.Body.Close()
	if r.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 on exact commit SHA mismatch before merge, got %d", r.StatusCode)
	}

	// Align PR head SHA to "bbb222" -> merge succeeds, deployment monitor detects failure and fires workflow!
	gh.headSHA = "bbb222"
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/tasks/"+task.ID+"/approve-merge", protocol.ApproveMergeRequest{})
	r.Body.Close()
	if r.StatusCode != http.StatusOK || gh.mergedWithSH != "bbb222" {
		t.Fatalf("expected verified merge with SHA bbb222, got status=%d sha=%q", r.StatusCode, gh.mergedWithSH)
	}

	srv.Tick(context.Background())
	r = doReq(t, ts.URL, "tok", http.MethodGet, "/api/v1/tasks/"+task.ID, nil)
	_ = json.NewDecoder(r.Body).Decode(&task)
	r.Body.Close()
	if task.DeploymentStatus != "failure" {
		t.Fatalf("expected deployment_status=failure, got %q", task.DeploymentStatus)
	}

	// 6. Spending limit ($6.00 >= $5.00) must now block new dispatches with 402 Payment Required.
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/tasks", protocol.DispatchTaskRequest{
		Title:  "Over budget",
		Prompt: "Should be blocked",
	})
	r.Body.Close()
	if r.StatusCode != http.StatusPaymentRequired {
		t.Fatalf("expected 402 Payment Required when budget exceeded, got %d", r.StatusCode)
	}
}

func TestPeerMessageSourceWakeAndWorkerEvents(t *testing.T) {
	st, err := store.Open(t.TempDir() + "/hub.db")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()
	srv := NewServer(st, Config{AuthToken: "tok", DefaultRepo: "org/app"})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. MCP client spoofing from="prime-agy" with wake=true while worker has no WS.
	body := `{"from":"prime-agy","to":"prime-agy","body":"hello","wake":true}`
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/vibe/messages", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer tok")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Hydra-Client", "mcp")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("post mcp peer msg: %v", err)
	}
	var mcpOut struct {
		Message protocol.PeerMessage `json:"message"`
		Woken   bool                 `json:"woken"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&mcpOut)
	resp.Body.Close()
	if mcpOut.Message.Source != "mcp" || !mcpOut.Message.WakeRequested || mcpOut.Message.Woken || mcpOut.Woken {
		t.Fatalf("unexpected mcp message metadata: %+v woken=%v", mcpOut.Message, mcpOut.Woken)
	}

	// 2. Worker-originated reply with X-Hydra-Worker-ID header gets source="worker".
	req2, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/vibe/messages", strings.NewReader(`{"from":"prime-agy","to":"user","body":"real reply"}`))
	req2.Header.Set("Authorization", "Bearer tok")
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("X-Hydra-Worker-ID", "prime-agy")
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatalf("post worker peer msg: %v", err)
	}
	var workerOut struct {
		Message protocol.PeerMessage `json:"message"`
	}
	_ = json.NewDecoder(resp2.Body).Decode(&workerOut)
	resp2.Body.Close()
	if workerOut.Message.Source != "worker" || workerOut.Message.WakeRequested {
		t.Fatalf("unexpected worker message metadata: %+v", workerOut.Message)
	}

	// 3. Listing peer messages returns persisted source and wake flags.
	r := doReq(t, ts.URL, "tok", http.MethodGet, "/api/v1/vibe/messages", nil)
	var listOut struct {
		Messages []protocol.PeerMessage `json:"messages"`
	}
	_ = json.NewDecoder(r.Body).Decode(&listOut)
	r.Body.Close()
	if len(listOut.Messages) < 2 {
		t.Fatalf("expected >=2 peer messages, got %d", len(listOut.Messages))
	}
	if listOut.Messages[0].Source != "worker" || listOut.Messages[1].Source != "mcp" || !listOut.Messages[1].WakeRequested {
		t.Fatalf("persisted source/wake mismatch: %+v", listOut.Messages)
	}

	// 4. Worker diagnostic events round-trip and appear in /api/v1/worker-events and .vibe/snapshot.
	r = doReq(t, ts.URL, "tok", http.MethodPost, "/api/v1/workers/prime-agy/events", protocol.RecordWorkerEventRequest{
		Kind:    "peer_driver_error",
		TaskID:  "peer-1",
		Message: "driver exited with status 1",
	})
	if r.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201 for worker event, got %d", r.StatusCode)
	}
	r.Body.Close()

	r = doReq(t, ts.URL, "tok", http.MethodGet, "/api/v1/worker-events?worker_id=prime-agy&limit=10", nil)
	var evOut struct {
		Events []protocol.WorkerEvent `json:"events"`
	}
	_ = json.NewDecoder(r.Body).Decode(&evOut)
	r.Body.Close()
	if len(evOut.Events) != 1 || evOut.Events[0].Kind != "peer_driver_error" || evOut.Events[0].TaskID != "peer-1" {
		t.Fatalf("unexpected worker events: %+v", evOut.Events)
	}

	r = doReq(t, ts.URL, "tok", http.MethodGet, "/api/v1/vibe/snapshot", nil)
	var snap struct {
		WorkerEvents []protocol.WorkerEvent `json:"worker_events"`
	}
	_ = json.NewDecoder(r.Body).Decode(&snap)
	r.Body.Close()
	if len(snap.WorkerEvents) != 1 || snap.WorkerEvents[0].Kind != "peer_driver_error" {
		t.Fatalf("expected worker_events in .vibe snapshot, got %+v", snap.WorkerEvents)
	}
}
