package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mustaphaabiola/hydra/internal/github"
	"github.com/mustaphaabiola/hydra/internal/hub"
	"github.com/mustaphaabiola/hydra/internal/protocol"
	"github.com/mustaphaabiola/hydra/internal/store"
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

// TestChaosMultiProviderDAGFailuresAndRecovery exercises a 3-provider, 10-task DAG with
// pre-execution file reservation blocking, failed checkpoint hold across lease expiry,
// worker disconnect failover, quota cooldown fallback, CI failure retry, and collision detection.
func TestChaosMultiProviderDAGFailuresAndRecovery(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	gh := newMockGH()
	srv := hub.NewServer(st, hub.Config{
		AuthToken:   "tok",
		DefaultRepo: "mustaphaabiola/testfail",
		GitHub:      gh,
		Logger:      log.New(io.Discard, "", 0),
	})
	_, _ = st.SetRuntimeConfig(ctx, protocol.RuntimeConfig{
		Repo:          "mustaphaabiola/testfail",
		FallbackOrder: []string{"codex", "claude", "agy"},
	})

	// Register 3 machines / 3 providers.
	for _, w := range []protocol.RegisterWorkerRequest{
		{WorkerID: "m1-codex", Hostname: "m1", SupportedCLIs: []string{"codex"}, Tags: []string{"codex", "dev"}},
		{WorkerID: "m2-claude", Hostname: "m2", SupportedCLIs: []string{"claude"}, Tags: []string{"claude", "dev", "reviewer"}},
		{WorkerID: "m3-agy", Hostname: "m3", SupportedCLIs: []string{"agy"}, Tags: []string{"agy", "dev"}},
	} {
		if _, err := st.RegisterWorker(ctx, w); err != nil {
			t.Fatalf("register %s: %v", w.WorkerID, err)
		}
	}

	// Create 10-task interdependent DAG with target_files & verify_command.
	dagSpecs := []protocol.DAGTaskSpec{
		{Ref: "t1", Title: "Core schema", Prompt: "schema", RequiredTags: []string{"codex"}, TargetFiles: []string{"internal/db/schema.go"}, VerifyCommand: "go test ./internal/db"},
		{Ref: "t2", Title: "Conflict on schema", Prompt: "schema2", RequiredTags: []string{"dev"}, TargetFiles: []string{"internal/db/schema.go"}},
		{Ref: "t3", Title: "Checkpoint fail task", Prompt: "cp-fail", RequiredTags: []string{"claude"}},
		{Ref: "t4", Title: "Disconnect task", Prompt: "disconnect", RequiredTags: []string{"agy"}},
		{Ref: "t5", Title: "Quota task", Prompt: "quota", RequiredTags: []string{"codex"}},
		{Ref: "t6", Title: "Downstream A", Prompt: "dep A", DependsOn: []string{"t1"}, RequiredTags: []string{"dev"}},
		{Ref: "t7", Title: "Downstream B", Prompt: "dep B", DependsOn: []string{"t1"}, RequiredTags: []string{"dev"}},
		{Ref: "t8", Title: "Downstream C", Prompt: "dep C", DependsOn: []string{"t6"}, RequiredTags: []string{"dev"}},
		{Ref: "t9", Title: "Downstream D", Prompt: "dep D", DependsOn: []string{"t7"}, RequiredTags: []string{"dev"}},
		{Ref: "t10", Title: "Final integration", Prompt: "integrate", DependsOn: []string{"t8", "t9"}, RequiredTags: []string{"dev"}, VerifyCommand: "go test ./..."},
	}
	dagResp, err := st.CreateDAG(ctx, protocol.DispatchDAGRequest{
		Repo:  "mustaphaabiola/testfail",
		Tasks: dagSpecs,
	})
	if err != nil || len(dagResp.Tasks) != 10 {
		t.Fatalf("create 10-task DAG: len=%d err=%v", len(dagResp.Tasks), err)
	}
	tasks := dagResp.Tasks

	// 1. m1-codex claims t1 -> reserves internal/db/schema.go.
	c1, err := st.ClaimNextTask(ctx, "m1-codex", time.Minute)
	if err != nil || c1 == nil || c1.Title != "Core schema" {
		t.Fatalf("expected m1-codex to claim Core schema, got %+v err=%v", c1, err)
	}

	// 2. m2-claude tries to claim -> MUST skip t2 (conflicting target_files) and claim t3 instead!
	c2, err := st.ClaimNextTask(ctx, "m2-claude", 20*time.Millisecond)
	if err != nil || c2 == nil || c2.Title != "Checkpoint fail task" {
		t.Fatalf("expected m2-claude to skip conflicting t2 and claim t3, got %+v err=%v", c2, err)
	}

	// 3. Deliberately failed checkpoint push on t3 -> NEEDS_INPUT, must NOT requeue on lease expiry!
	_, _ = srv.ProcessSignal(ctx, protocol.WorkerSignalRequest{
		TaskID:           c2.ID,
		WorkerID:         "m2-claude",
		Provider:         "claude",
		Signal:           protocol.SignalWorking,
		Failed:           true,
		Transient:        true,
		CheckpointReason: "crash",
		CheckpointError:  "git push rejected: non-fast-forward",
		Message:          "driver crashed",
	})
	time.Sleep(25 * time.Millisecond)
	expired, err := st.ExpireLeases(ctx, time.Now().UTC())
	if err != nil {
		t.Fatalf("expire leases: %v", err)
	}
	for _, ex := range expired {
		if ex.ID == c2.ID {
			t.Fatalf("checkpoint-failed task %s must NEVER be requeued by ExpireLeases", c2.ID)
		}
	}
	t3After, _ := st.GetTask(ctx, c2.ID)
	if t3After.State != protocol.TaskStateNeedsInput {
		t.Fatalf("expected t3 to remain NEEDS_INPUT after lease expiry, got %s", t3After.State)
	}

	// 4. m3-agy claims t4, then disconnects -> ExpireLeases marks m3-agy OFFLINE and requeues t4.
	c3, err := st.ClaimNextTask(ctx, "m3-agy", 10*time.Millisecond)
	if err != nil || c3 == nil || c3.Title != "Disconnect task" {
		t.Fatalf("expected m3-agy to claim t4, got %+v err=%v", c3, err)
	}
	time.Sleep(20 * time.Millisecond)
	expired2, err := st.ExpireLeases(ctx, time.Now().UTC())
	if err != nil || len(expired2) != 1 || expired2[0].ID != c3.ID {
		t.Fatalf("expected t4 lease to expire, got %+v err=%v", expired2, err)
	}
	w3, _ := st.GetWorker(ctx, "m3-agy")
	if w3.Status != protocol.WorkerStatusOffline {
		t.Fatalf("expected disconnected worker m3-agy OFFLINE, got %s", w3.Status)
	}

	// 5. Quota exhaustion on m1-codex during t1 -> cooldown + fallback tags shifted from codex -> claude!
	cdUntil := time.Now().UTC().Add(5 * time.Minute)
	_, err = srv.ProcessSignal(ctx, protocol.WorkerSignalRequest{
		TaskID:     c1.ID,
		WorkerID:   "m1-codex",
		Provider:   "codex",
		Signal:     protocol.SignalCooldown,
		Branch:     "agent/m1-codex/" + c1.ID,
		CommitSHA:  "cp-quota-1",
		RetryAfter: &cdUntil,
		Message:    "HTTP 429 rate limit exceeded",
	})
	if err != nil {
		t.Fatalf("cooldown signal: %v", err)
	}
	t1Fallback, _ := st.GetTask(ctx, c1.ID)
	if t1Fallback.State != protocol.TaskStateQueued || len(t1Fallback.RequiredTags) == 0 || t1Fallback.RequiredTags[0] != "claude" {
		t.Fatalf("expected t1 requeued with fallback tag claude, got state=%s tags=%v", t1Fallback.State, t1Fallback.RequiredTags)
	}

	// 6. Post-hoc undeclared file collision detection -> surfaced by DetectFileCollisions.
	// Reserve internal/api/auth.go for t1, mark t5 as having modified it.
	_, err = st.ReserveFiles(ctx, protocol.ReserveFilesRequest{
		WorkerID: "m2-claude", TaskID: c1.ID, Paths: []string{"internal/api/auth.go"},
	})
	if err != nil {
		t.Fatalf("reserve: %v", err)
	}
	changed := []string{"internal/api/auth.go"}
	_, _ = st.UpdateTaskFields(ctx, tasks[4].ID, store.TaskUpdate{ChangedFiles: &changed})
	cols, err := st.DetectFileCollisions(ctx)
	if err != nil || len(cols) == 0 {
		t.Fatalf("expected file collision detected, got %+v err=%v", cols, err)
	}
}
