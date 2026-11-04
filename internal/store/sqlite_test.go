package store

import (
	"context"
	"github.com/mustaphaabiola/hydra/internal/protocol"
	"testing"
	"time"
)

func TestStoreLeasingCooldownAndExpiry(t *testing.T) {
	ctx := context.Background()
	st, err := Open(":memory:")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// Register two Codex workers and one Claude reviewer.
	_, err = st.RegisterWorker(ctx, protocol.RegisterWorkerRequest{
		WorkerID:      "codex-1",
		Hostname:      "mac-a",
		SupportedCLIs: []string{"codex"},
		Tags:          []string{"codex", "chatgpt-oauth"},
	})
	if err != nil {
		t.Fatalf("register codex-1: %v", err)
	}
	_, err = st.RegisterWorker(ctx, protocol.RegisterWorkerRequest{
		WorkerID:      "codex-2",
		Hostname:      "mac-b",
		SupportedCLIs: []string{"codex"},
		Tags:          []string{"codex", "chatgpt-oauth"},
	})
	if err != nil {
		t.Fatalf("register codex-2: %v", err)
	}
	_, err = st.RegisterWorker(ctx, protocol.RegisterWorkerRequest{
		WorkerID:      "claude-1",
		Hostname:      "linux-c",
		SupportedCLIs: []string{"claude"},
		Tags:          []string{"claude", "reviewer"},
	})
	if err != nil {
		t.Fatalf("register claude-1: %v", err)
	}

	task, err := st.CreateTask(ctx, protocol.DispatchTaskRequest{
		Title:        "Add auth middleware",
		Prompt:       "Implement bearer auth",
		RequiredTags: []string{"codex"},
		BaseBranch:   "main",
	})
	if err != nil {
		t.Fatalf("create task: %v", err)
	}

	// Claude reviewer should NOT claim a codex task.
	claimed, err := st.ClaimNextTask(ctx, "claude-1", time.Minute)
	if err != nil || claimed != nil {
		t.Fatalf("expected claude-1 not to claim codex task, got %v err=%v", claimed, err)
	}

	// Codex-1 claims the task.
	claimed, err = st.ClaimNextTask(ctx, "codex-1", time.Minute)
	if err != nil || claimed == nil || claimed.ID != task.ID {
		t.Fatalf("expected codex-1 to claim task, got %v err=%v", claimed, err)
	}
	if claimed.State != protocol.TaskStateLeased {
		t.Fatalf("expected LEASED, got %s", claimed.State)
	}

	// Transition to RUNNING and record branch + commit SHA.
	_, err = st.TransitionTask(ctx, task.ID, protocol.TaskStateRunning, "codex-1", "started")
	if err != nil {
		t.Fatalf("transition RUNNING: %v", err)
	}
	branch := "agent/codex-1/" + task.ID
	sha := "abc123def456"
	_, err = st.UpdateTaskFields(ctx, task.ID, TaskUpdate{Branch: &branch, LastCommitSHA: &sha})
	if err != nil {
		t.Fatalf("update git fields: %v", err)
	}

	// Simulate COOLDOWN on codex-1 -> task must re-queue preserving branch & SHA.
	requeued, err := st.SetWorkerCooldown(ctx, "codex-1", time.Now().UTC().Add(10*time.Minute), "429 rate limit")
	if err != nil || requeued == nil {
		t.Fatalf("cooldown requeue failed: %v", err)
	}
	if requeued.State != protocol.TaskStateQueued || requeued.Branch != branch || requeued.LastCommitSHA != sha {
		t.Fatalf("expected QUEUED with preserved branch/sha, got state=%s branch=%s sha=%s", requeued.State, requeued.Branch, requeued.LastCommitSHA)
	}

	// codex-1 cannot claim while in cooldown.
	if _, err := st.ClaimNextTask(ctx, "codex-1", time.Minute); err != ErrWorkerUnavailable {
		t.Fatalf("expected ErrWorkerUnavailable for cooled-down worker, got %v", err)
	}

	// codex-2 claims the re-queued task with preserved branch & commit SHA.
	claimed2, err := st.ClaimNextTask(ctx, "codex-2", 10*time.Millisecond)
	if err != nil || claimed2 == nil || claimed2.ID != task.ID {
		t.Fatalf("expected codex-2 to claim requeued task, got %v err=%v", claimed2, err)
	}
	if claimed2.Branch != branch || claimed2.LastCommitSHA != sha {
		t.Fatalf("expected preserved branch/sha on failover")
	}

	// Wait for lease expiration -> codex-2 marked OFFLINE, task returned to QUEUED.
	time.Sleep(25 * time.Millisecond)
	expired, err := st.ExpireLeases(ctx, time.Now().UTC())
	if err != nil || len(expired) != 1 || expired[0].ID != task.ID {
		t.Fatalf("expected 1 expired task, got %v err=%v", expired, err)
	}
	w2, _ := st.GetWorker(ctx, "codex-2")
	if w2.Status != protocol.WorkerStatusOffline {
		t.Fatalf("expected codex-2 OFFLINE, got %s", w2.Status)
	}

	// Steer message persistence & ACK (FR-20).
	sm, err := st.EnqueueSteer(ctx, task.ID, "codex-2", "commander", "Please add tests")
	if err != nil {
		t.Fatalf("enqueue steer: %v", err)
	}
	pending, err := st.GetPendingSteers(ctx, task.ID)
	if err != nil || len(pending) != 1 || pending[0].ID != sm.ID {
		t.Fatalf("expected 1 pending steer, got %v err=%v", pending, err)
	}
	if err := st.AckSteer(ctx, sm.ID, "codex-2"); err != nil {
		t.Fatalf("ack steer: %v", err)
	}
	pending, _ = st.GetPendingSteers(ctx, task.ID)
	if len(pending) != 0 {
		t.Fatalf("expected 0 pending steers after ack, got %d", len(pending))
	}
}

func TestExpireLeasesDoesNotRequeueNeedsInput(t *testing.T) {
	ctx := context.Background()
	st, err := Open(":memory:")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	_, _ = st.RegisterWorker(ctx, protocol.RegisterWorkerRequest{
		WorkerID: "w-1", Hostname: "m1", SupportedCLIs: []string{"codex"}, Tags: []string{"codex"},
	})
	task, err := st.CreateTask(ctx, protocol.DispatchTaskRequest{
		Title: "Checkpoint protected", Prompt: "work", RequiredTags: []string{"codex"},
	})
	if err != nil {
		t.Fatalf("create task: %v", err)
	}
	if _, err := st.ClaimNextTask(ctx, "w-1", 10*time.Millisecond); err != nil {
		t.Fatalf("claim: %v", err)
	}
	if _, err := st.TransitionTask(ctx, task.ID, protocol.TaskStateRunning, "w-1", "running"); err != nil {
		t.Fatalf("running: %v", err)
	}
	held, err := st.TransitionTask(ctx, task.ID, protocol.TaskStateNeedsInput, "w-1", "checkpoint push failed")
	if err != nil {
		t.Fatalf("needs_input: %v", err)
	}
	if held.LeaseExpiresAt != nil {
		t.Fatalf("expected nil lease_expires_at in NEEDS_INPUT, got %v", held.LeaseExpiresAt)
	}

	time.Sleep(25 * time.Millisecond)
	expired, err := st.ExpireLeases(ctx, time.Now().UTC().Add(time.Hour))
	if err != nil {
		t.Fatalf("expire leases: %v", err)
	}
	if len(expired) != 0 {
		t.Fatalf("expected 0 expired tasks for NEEDS_INPUT, got %+v", expired)
	}
	after, _ := st.GetTask(ctx, task.ID)
	if after.State != protocol.TaskStateNeedsInput {
		t.Fatalf("expected task to remain NEEDS_INPUT, got %s", after.State)
	}
}
