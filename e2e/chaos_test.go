package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/mustaphaabiola/hydra/internal/github"
	"github.com/mustaphaabiola/hydra/internal/hub"
	"github.com/mustaphaabiola/hydra/internal/protocol"
	"github.com/mustaphaabiola/hydra/internal/store"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestHordeStyleLostPRResponseRestartAndExactOnceMerge simulates losing GitHub's HTTP response
// immediately after PR creation, restarting the Hub daemon on the same SQLite DB, rediscovering
// the existing PR without duplicates, verifying CI checks, merging exactly once, and observing
// asynchronous deployment progression (none -> pending -> success).
func TestHordeStyleLostPRResponseRestartAndExactOnceMerge(t *testing.T) {
	ctx := context.Background()
	dbPath := t.TempDir() + "/hydra-horde.db"

	var (
		mu              sync.Mutex
		prCreateCount   int
		prPatchCount    int
		mergeCount      int
		mergedHeadSHA   string
		prOpen          = map[string]int{} // head branch -> PR number
		ciState         = "success"
		deployState     = "none"
		dropFirstPRResp = true
	)

	ghHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")

		p := r.URL.Path
		switch {
		case r.Method == http.MethodGet && p == "/repos/mustaphaabiola/testfail/pulls":
			headParam := r.URL.Query().Get("head")
			var list []map[string]any
			for br, num := range prOpen {
				if headParam == "" || strings.HasSuffix(headParam, ":"+br) || headParam == br {
					list = append(list, map[string]any{
						"number":   num,
						"html_url": fmt.Sprintf("https://github.com/mustaphaabiola/testfail/pull/%d", num),
						"state":    "open",
					})
				}
			}
			_ = json.NewEncoder(w).Encode(list)

		case r.Method == http.MethodPost && p == "/repos/mustaphaabiola/testfail/pulls":
			var body struct {
				Head string `json:"head"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			prCreateCount++
			num := prCreateCount
			prOpen[body.Head] = num
			if dropFirstPRResp {
				dropFirstPRResp = false
				// PR was created server-side on GitHub, but Hydra loses the HTTP response!
				w.WriteHeader(http.StatusBadGateway)
				_, _ = w.Write([]byte(`{"message":"simulated lost response after PR creation"}`))
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"number":   num,
				"html_url": fmt.Sprintf("https://github.com/mustaphaabiola/testfail/pull/%d", num),
				"state":    "open",
			})

		case r.Method == http.MethodPatch && strings.HasPrefix(p, "/repos/mustaphaabiola/testfail/pulls/"):
			prPatchCount++
			_ = json.NewEncoder(w).Encode(map[string]any{
				"number":   1,
				"html_url": "https://github.com/mustaphaabiola/testfail/pull/1",
				"state":    "open",
			})

		case r.Method == http.MethodGet && p == "/repos/mustaphaabiola/testfail/pulls/1":
			mergeable := true
			_ = json.NewEncoder(w).Encode(map[string]any{
				"number":          1,
				"html_url":        "https://github.com/mustaphaabiola/testfail/pull/1",
				"state":           "open",
				"mergeable":       &mergeable,
				"mergeable_state": "clean",
				"head":            map[string]any{"sha": "sha-horde-1"},
			})

		case r.Method == http.MethodPut && p == "/repos/mustaphaabiola/testfail/pulls/1/merge":
			var body struct {
				SHA string `json:"sha"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			mergeCount++
			mergedHeadSHA = body.SHA
			_ = json.NewEncoder(w).Encode(map[string]any{"sha": "merge-sha-1", "merged": true})

		case r.Method == http.MethodGet && strings.Contains(p, "/check-runs"):
			conclusion := "success"
			if ciState != "success" {
				conclusion = ciState
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"total_count": 1,
				"check_runs": []map[string]any{
					{"name": "ci/test", "status": "completed", "conclusion": conclusion},
				},
			})

		case r.Method == http.MethodGet && strings.HasSuffix(p, "/status"):
			_ = json.NewEncoder(w).Encode(map[string]any{"state": ciState, "statuses": []any{}})

		case r.Method == http.MethodGet && p == "/repos/mustaphaabiola/testfail/deployments":
			if deployState == "none" {
				_ = json.NewEncoder(w).Encode([]any{})
				return
			}
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"id": 99, "environment": "production"},
			})

		case r.Method == http.MethodGet && p == "/repos/mustaphaabiola/testfail/deployments/99/statuses":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"state": deployState, "description": "deploy " + deployState},
			})

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ghHTTP.Close()

	newGHClient := func() github.Client {
		return github.NewRESTClient(github.Config{
			Token:   "test-tok",
			BaseURL: ghHTTP.URL,
		})
	}

	// --- Phase 1: Hub #1 submits commit, GitHub creates PR #1, response is lost ---
	st1, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("open store 1: %v", err)
	}
	srv1 := hub.NewServer(st1, hub.Config{
		AuthToken:   "tok",
		DefaultRepo: "mustaphaabiola/testfail",
		GitHub:      newGHClient(),
		Logger:      log.New(io.Discard, "", 0),
	})
	_, _ = st1.RegisterWorker(ctx, protocol.RegisterWorkerRequest{
		WorkerID: "w-codex", Hostname: "m1", SupportedCLIs: []string{"codex"}, Tags: []string{"codex"},
	})
	task, err := st1.CreateTask(ctx, protocol.DispatchTaskRequest{
		Title:        "Idempotent PR merge",
		Prompt:       "Ship feature",
		Repo:         "mustaphaabiola/testfail",
		RequiredTags: []string{"codex"},
		Pipeline: []protocol.PipelineStage{
			{Kind: protocol.StageImplement, RequiredTags: []string{"codex"}},
			{Kind: protocol.StageMerge},
		},
	})
	if err != nil {
		t.Fatalf("create task: %v", err)
	}
	if _, err := st1.ClaimNextTask(ctx, "w-codex", time.Minute); err != nil {
		t.Fatalf("claim: %v", err)
	}

	afterSub, err := srv1.ProcessSignal(ctx, protocol.WorkerSignalRequest{
		TaskID:    task.ID,
		WorkerID:  "w-codex",
		Provider:  "codex",
		Signal:    protocol.SignalSubmitted,
		Branch:    "agent/w-codex/" + task.ID,
		CommitSHA: "sha-horde-1",
		Message:   "done",
	})
	if err != nil {
		t.Fatalf("process signal: %v", err)
	}
	if afterSub.State != protocol.TaskStateCIPending || afterSub.PRNumber != 0 {
		t.Fatalf("expected CI_PENDING with lost PR number (0), got state=%s pr=%d", afterSub.State, afterSub.PRNumber)
	}
	// Simulate Hub daemon crash/restart!
	_ = st1.Close()

	// --- Phase 2: Hub #2 restarts on same DB, rediscovers PR #1, verifies CI, merges exactly once ---
	st2, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("open store 2: %v", err)
	}
	defer st2.Close()
	srv2 := hub.NewServer(st2, hub.Config{
		AuthToken:   "tok",
		DefaultRepo: "mustaphaabiola/testfail",
		GitHub:      newGHClient(),
		Logger:      log.New(io.Discard, "", 0),
	})

	// Tick 1: reconciles existing PR #1 (PATCH, no duplicate POST), checks CI, merges exactly once.
	srv2.Tick(ctx)
	cur, err := st2.GetTask(ctx, task.ID)
	if err != nil {
		t.Fatalf("get task after tick 1: %v", err)
	}
	if cur.PRNumber != 1 || cur.State != protocol.TaskStateMerged {
		t.Fatalf("expected PR #1 rediscovered and MERGED, got pr=%d state=%s", cur.PRNumber, cur.State)
	}

	// Tick 2 while deployment is still "none" (not yet created on GitHub): must stay non-terminal and NOT re-merge.
	srv2.Tick(ctx)
	// Tick 3: deployment transitions to "pending", then "success".
	mu.Lock()
	deployState = "pending"
	mu.Unlock()
	srv2.Tick(ctx)

	mu.Lock()
	deployState = "success"
	mu.Unlock()
	srv2.Tick(ctx)

	finalTask, _ := st2.GetTask(ctx, task.ID)
	mu.Lock()
	gotCreates, gotPatches, gotMerges, gotSHA := prCreateCount, prPatchCount, mergeCount, mergedHeadSHA
	mu.Unlock()

	if gotCreates != 1 {
		t.Fatalf("expected exactly 1 PR creation (zero duplicates), got %d", gotCreates)
	}
	if gotPatches < 1 {
		t.Fatalf("expected PR reconciliation PATCH on existing PR #1, got %d", gotPatches)
	}
	if gotMerges != 1 || gotSHA != "sha-horde-1" {
		t.Fatalf("expected exact-once verified merge of sha-horde-1, got merges=%d sha=%q", gotMerges, gotSHA)
	}
	if finalTask.DeploymentStatus != "success" {
		t.Fatalf("expected deployment_status=success after none->pending->success, got %q", finalTask.DeploymentStatus)
	}
}
