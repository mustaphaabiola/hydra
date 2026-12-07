package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/mustaphaabiola/hydra/internal/github"
	"github.com/mustaphaabiola/hydra/internal/protocol"
	"github.com/mustaphaabiola/hydra/internal/store"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

type fakeGitHub struct {
	mu       sync.Mutex
	ciState  string
	merged   bool
	comments []string
	prCount  int
}

func (f *fakeGitHub) CreateOrUpdatePR(_ context.Context, _, _, _, _, _ string) (*github.PRInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.prCount == 0 {
		f.prCount = 1
	}
	return &github.PRInfo{Number: f.prCount, HTMLURL: "https://github.com/acme/repo/pull/1", State: "open"}, nil
}

func (f *fakeGitHub) GetCIStatus(_ context.Context, _, _ string) (*github.CIResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return &github.CIResult{State: f.ciState, Summary: "ci=" + f.ciState}, nil
}

func (f *fakeGitHub) GetPR(_ context.Context, _ string, prNumber int) (*github.PRInfo, error) {
	m := true
	return &github.PRInfo{Number: prNumber, Mergeable: &m, MergeableState: "clean"}, nil
}

func (f *fakeGitHub) MergePR(_ context.Context, _ string, _ int, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.merged = true
	return nil
}

func (f *fakeGitHub) PostPRComment(_ context.Context, _ string, _ int, body string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.comments = append(f.comments, body)
	return nil
}

func (f *fakeGitHub) WriteAgentState(_ context.Context, _, _, _, _ string) error { return nil }

func doReq(t *testing.T, baseURL, token, method, path string, body any) *http.Response {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		_ = json.NewEncoder(&buf).Encode(body)
	}
	req, err := http.NewRequest(method, baseURL+path, &buf)
	if err != nil {
		t.Fatalf("new req: %v", err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do req: %v", err)
	}
	return resp
}

func TestHubPipelineAndAuth(t *testing.T) {
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	gh := &fakeGitHub{ciState: "success"}
	srv := NewServer(st, Config{
		AuthToken:     "secret-token",
		DefaultRepo:   "acme/repo",
		LeaseDuration: time.Minute,
		GitHub:        gh,
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Auth check (FR-22).
	resp := doReq(t, ts.URL, "wrong", http.MethodGet, "/api/v1/workers", nil)
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", resp.StatusCode)
	}
	resp.Body.Close()

	// Register codex + claude workers.
	for _, w := range []protocol.RegisterWorkerRequest{
		{WorkerID: "codex-a", Hostname: "host-a", SupportedCLIs: []string{"codex"}, Tags: []string{"codex"}},
		{WorkerID: "claude-r", Hostname: "host-b", SupportedCLIs: []string{"claude"}, Tags: []string{"claude", "reviewer"}},
	} {
		r := doReq(t, ts.URL, "secret-token", http.MethodPost, "/api/v1/workers/register", w)
		if r.StatusCode != http.StatusOK {
			t.Fatalf("register worker failed: %d", r.StatusCode)
		}
		r.Body.Close()
	}

	// Dispatch pipeline: implement[codex] -> review[claude] -> merge.
	r := doReq(t, ts.URL, "secret-token", http.MethodPost, "/api/v1/tasks", protocol.DispatchTaskRequest{
		Title:  "Implement feature X",
		Prompt: "Build feature X with tests",
		Pipeline: []protocol.PipelineStage{
			{Kind: protocol.StageImplement, RequiredTags: []string{"codex"}},
			{Kind: protocol.StageReview, RequiredTags: []string{"claude", "reviewer"}},
			{Kind: protocol.StageMerge},
		},
	})
	var task protocol.Task
	_ = json.NewDecoder(r.Body).Decode(&task)
	r.Body.Close()

	// Codex claims and submits.
	r = doReq(t, ts.URL, "secret-token", http.MethodPost, "/api/v1/tasks/claim", protocol.ClaimTaskRequest{WorkerID: "codex-a"})
	var claim protocol.ClaimTaskResponse
	_ = json.NewDecoder(r.Body).Decode(&claim)
	r.Body.Close()
	if claim.Task == nil || claim.Task.ID != task.ID {
		t.Fatalf("codex-a failed to claim task")
	}

	r = doReq(t, ts.URL, "secret-token", http.MethodPost, "/api/v1/tasks/"+task.ID+"/signal", protocol.WorkerSignalRequest{
		WorkerID:  "codex-a",
		Signal:    protocol.SignalSubmitted,
		Branch:    "agent/codex-a/" + task.ID,
		CommitSHA: "deadbeef1",
		Message:   "Implemented feature X",
	})
	_ = json.NewDecoder(r.Body).Decode(&task)
	r.Body.Close()
	if task.State != protocol.TaskStateCIPending || task.PRNumber != 1 {
		t.Fatalf("expected CI_PENDING with PR #1, got state=%s pr=%d", task.State, task.PRNumber)
	}

	// Run CI tick -> should advance to REVIEW.
	srv.Tick(context.Background())
	r = doReq(t, ts.URL, "secret-token", http.MethodGet, "/api/v1/tasks/"+task.ID, nil)
	_ = json.NewDecoder(r.Body).Decode(&task)
	r.Body.Close()
	if task.State != protocol.TaskStateReview {
		t.Fatalf("expected REVIEW after green CI, got %s", task.State)
	}

	// Claude reviewer claims and approves -> auto-merges!
	r = doReq(t, ts.URL, "secret-token", http.MethodPost, "/api/v1/tasks/claim", protocol.ClaimTaskRequest{WorkerID: "claude-r"})
	_ = json.NewDecoder(r.Body).Decode(&claim)
	r.Body.Close()
	if claim.Task == nil || claim.Task.ID != task.ID {
		t.Fatalf("claude-r failed to claim review task")
	}

	r = doReq(t, ts.URL, "secret-token", http.MethodPost, "/api/v1/tasks/"+task.ID+"/signal", protocol.WorkerSignalRequest{
		WorkerID: "claude-r",
		Signal:   protocol.SignalSubmitted,
		Review:   &protocol.ReviewResult{Verdict: protocol.VerdictApproved, Summary: "LGTM!"},
	})
	_ = json.NewDecoder(r.Body).Decode(&task)
	r.Body.Close()
	if task.State != protocol.TaskStateMerged || !gh.merged {
		t.Fatalf("expected MERGED after review approval, got state=%s merged=%v", task.State, gh.merged)
	}
}
