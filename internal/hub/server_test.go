package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mustaphaabiola/hydra/internal/github"
	"github.com/mustaphaabiola/hydra/internal/protocol"
	"github.com/mustaphaabiola/hydra/internal/store"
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

func TestHostTargetingDefaultTagsAndPauseResume(t *testing.T) {
	st, err := store.Open(t.TempDir() + "/hub.db")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	srv := NewServer(st, Config{AuthToken: "secret-token", DefaultRepo: "org/app"})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Register agy on alice and agy + codex on bob.
	for _, w := range []protocol.RegisterWorkerRequest{
		{WorkerID: "alice-agy", Hostname: "alice.local", SupportedCLIs: []string{"agy"}, Tags: []string{"agy", "alice"}},
		{WorkerID: "bob-agy", Hostname: "bob.local", SupportedCLIs: []string{"agy"}, Tags: []string{"agy", "bob"}},
		{WorkerID: "bob-codex", Hostname: "bob.local", SupportedCLIs: []string{"codex"}, Tags: []string{"codex", "bob"}},
	} {
		r := doReq(t, ts.URL, "secret-token", http.MethodPost, "/api/v1/workers/register", w)
		r.Body.Close()
		if r.StatusCode != http.StatusOK {
			t.Fatalf("register %s: %d", w.WorkerID, r.StatusCode)
		}
	}

	// Set default_tags to ["agy", "alice"] (i.e. "agy on alice").
	r := doReq(t, ts.URL, "secret-token", http.MethodPost, "/api/v1/config", map[string]any{
		"default_tags": []string{"agy", "alice"},
	})
	var rc protocol.RuntimeConfig
	_ = json.NewDecoder(r.Body).Decode(&rc)
	r.Body.Close()
	if r.StatusCode != http.StatusOK || len(rc.DefaultTags) != 2 {
		t.Fatalf("set default_tags failed: status=%d cfg=%+v", r.StatusCode, rc)
	}

	// Dispatch an untagged task -> should inherit ["agy", "alice"].
	r = doReq(t, ts.URL, "secret-token", http.MethodPost, "/api/v1/tasks", protocol.DispatchTaskRequest{
		Title:  "Alice task",
		Prompt: "Run on alice",
	})
	var task protocol.Task
	_ = json.NewDecoder(r.Body).Decode(&task)
	r.Body.Close()
	if r.StatusCode != http.StatusCreated {
		t.Fatalf("dispatch task: %d", r.StatusCode)
	}

	// bob-agy and bob-codex must NOT claim it.
	for _, wid := range []string{"bob-agy", "bob-codex"} {
		r = doReq(t, ts.URL, "secret-token", http.MethodPost, "/api/v1/tasks/claim", protocol.ClaimTaskRequest{WorkerID: wid})
		var claim protocol.ClaimTaskResponse
		_ = json.NewDecoder(r.Body).Decode(&claim)
		r.Body.Close()
		if claim.Task != nil {
			t.Fatalf("%s should not have claimed alice task", wid)
		}
	}

	// Pause alice-agy -> even alice-agy must NOT claim while paused.
	r = doReq(t, ts.URL, "secret-token", http.MethodPost, "/api/v1/workers/alice-agy/pause", nil)
	var w protocol.Worker
	_ = json.NewDecoder(r.Body).Decode(&w)
	r.Body.Close()
	if r.StatusCode != http.StatusOK || w.Status != protocol.WorkerStatusPaused {
		t.Fatalf("pause alice-agy failed: status=%d worker=%+v", r.StatusCode, w)
	}

	r = doReq(t, ts.URL, "secret-token", http.MethodPost, "/api/v1/tasks/claim", protocol.ClaimTaskRequest{WorkerID: "alice-agy"})
	var claim protocol.ClaimTaskResponse
	_ = json.NewDecoder(r.Body).Decode(&claim)
	r.Body.Close()
	if claim.Task != nil {
		t.Fatalf("paused alice-agy should not claim task")
	}

	// Resume alice-agy -> now it claims the task.
	r = doReq(t, ts.URL, "secret-token", http.MethodPost, "/api/v1/workers/alice-agy/resume", nil)
	_ = json.NewDecoder(r.Body).Decode(&w)
	r.Body.Close()
	if r.StatusCode != http.StatusOK || w.Status != protocol.WorkerStatusOnline {
		t.Fatalf("resume alice-agy failed: status=%d worker=%+v", r.StatusCode, w)
	}

	r = doReq(t, ts.URL, "secret-token", http.MethodPost, "/api/v1/tasks/claim", protocol.ClaimTaskRequest{WorkerID: "alice-agy"})
	_ = json.NewDecoder(r.Body).Decode(&claim)
	r.Body.Close()
	if claim.Task == nil || claim.Task.ID != task.ID {
		t.Fatalf("resumed alice-agy should claim task %s, got %+v", task.ID, claim.Task)
	}

	// Updating repo alone must preserve default_tags.
	r = doReq(t, ts.URL, "secret-token", http.MethodPost, "/api/v1/config", map[string]any{
		"repo": "org/other-app",
	})
	var rcRepo protocol.RuntimeConfig
	_ = json.NewDecoder(r.Body).Decode(&rcRepo)
	r.Body.Close()
	if rcRepo.Repo != "org/other-app" || len(rcRepo.DefaultTags) != 2 {
		t.Fatalf("updating repo should preserve default_tags, got %+v", rcRepo)
	}

	// Clearing default_tags with [] allows any online worker to claim untagged tasks.
	r = doReq(t, ts.URL, "secret-token", http.MethodPost, "/api/v1/config", map[string]any{
		"default_tags": []string{},
	})
	var rcCleared protocol.RuntimeConfig
	_ = json.NewDecoder(r.Body).Decode(&rcCleared)
	r.Body.Close()
	if len(rcCleared.DefaultTags) != 0 {
		t.Fatalf("expected cleared default_tags, got %v", rcCleared.DefaultTags)
	}
}

func TestRepoLessTaskSubmission(t *testing.T) {
	st, err := store.Open(t.TempDir() + "/hub.db")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// No DefaultRepo configured on Hub.
	srv := NewServer(st, Config{AuthToken: "secret-token"})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	r := doReq(t, ts.URL, "secret-token", http.MethodPost, "/api/v1/workers/register", protocol.RegisterWorkerRequest{
		WorkerID:      "prime-claude",
		Hostname:      "prime",
		SupportedCLIs: []string{"claude"},
		Tags:          []string{"claude", "prime"},
	})
	r.Body.Close()

	r = doReq(t, ts.URL, "secret-token", http.MethodPost, "/api/v1/tasks", protocol.DispatchTaskRequest{
		Title:        "Say hello",
		Prompt:       "Reply with hello world",
		RequiredTags: []string{"claude", "prime"},
	})
	var task protocol.Task
	_ = json.NewDecoder(r.Body).Decode(&task)
	r.Body.Close()
	if r.StatusCode != http.StatusCreated {
		t.Fatalf("dispatch repo-less task: %d", r.StatusCode)
	}
	if task.ID == "" || strings.HasPrefix(task.ID, "task-") {
		t.Fatalf("expected mythic human-friendly task ID, got %q", task.ID)
	}

	r = doReq(t, ts.URL, "secret-token", http.MethodPost, "/api/v1/tasks/claim", protocol.ClaimTaskRequest{WorkerID: "prime-claude"})
	var claim protocol.ClaimTaskResponse
	_ = json.NewDecoder(r.Body).Decode(&claim)
	r.Body.Close()
	if claim.Task == nil || claim.Task.ID != task.ID {
		t.Fatalf("expected prime-claude to claim repo-less task")
	}

	// Submit without commit_sha -> should succeed and transition to APPROVED with response in summary.
	r = doReq(t, ts.URL, "secret-token", http.MethodPost, "/api/v1/tasks/"+task.ID+"/signal", protocol.WorkerSignalRequest{
		WorkerID: "prime-claude",
		Signal:   protocol.SignalSubmitted,
		Message:  "hello world",
	})
	_ = json.NewDecoder(r.Body).Decode(&task)
	r.Body.Close()
	if r.StatusCode != http.StatusOK || task.State != protocol.TaskStateApproved || task.Summary != "hello world" {
		t.Fatalf("expected APPROVED repo-less task with summary 'hello world', got status=%d state=%s summary=%q", r.StatusCode, task.State, task.Summary)
	}
}
