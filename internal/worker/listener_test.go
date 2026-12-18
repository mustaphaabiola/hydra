package worker

import (
	"context"
	"github.com/mustaphaabiola/hydra/internal/protocol"
	"os"
	"path/filepath"
	"testing"
)

func initBareAndSeedRepo(t *testing.T) string {
	t.Helper()
	tmp := t.TempDir()
	bare := filepath.Join(tmp, "origin.git")
	seed := filepath.Join(tmp, "seed")
	ctx := context.Background()

	if _, err := runGit(ctx, tmp, "init", "--bare", "-b", "main", bare); err != nil {
		t.Fatalf("init bare: %v", err)
	}
	if _, err := runGit(ctx, tmp, "clone", bare, seed); err != nil {
		t.Fatalf("clone seed: %v", err)
	}
	_, _ = runGit(ctx, seed, "config", "user.name", "seed")
	_, _ = runGit(ctx, seed, "config", "user.email", "seed@test.local")
	if err := os.WriteFile(filepath.Join(seed, "README.md"), []byte("# Hydra Test Repo\n"), 0o644); err != nil {
		t.Fatalf("write readme: %v", err)
	}
	if _, err := runGit(ctx, seed, "add", "."); err != nil {
		t.Fatalf("add: %v", err)
	}
	if _, err := runGit(ctx, seed, "commit", "-m", "initial commit"); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if _, err := runGit(ctx, seed, "push", "-u", "origin", "main"); err != nil {
		t.Fatalf("push main: %v", err)
	}
	return bare
}

func TestGitWorkspaceBranchIsolationAndFailoverResume(t *testing.T) {
	bare := initBareAndSeedRepo(t)
	ctx := context.Background()

	// Worker A creates isolated branch agent/codex-a/task-1 and pushes partial work.
	gwA := &GitWorkspace{RepoURL: bare, WorkDir: filepath.Join(t.TempDir(), "ws-a")}
	task := &protocol.Task{ID: "task-1", Title: "Feature", BaseBranch: "main"}
	wsA, branchA, err := gwA.Prepare(ctx, "codex-a", task)
	if err != nil {
		t.Fatalf("prepare A: %v", err)
	}
	if branchA != "agent/codex-a/task-1" {
		t.Fatalf("unexpected branch: %s", branchA)
	}
	if err := os.WriteFile(filepath.Join(wsA, "part1.txt"), []byte("from worker A\n"), 0o644); err != nil {
		t.Fatalf("write part1: %v", err)
	}
	shaA, err := gwA.CommitAndPush(ctx, wsA, branchA, "worker A checkpoint")
	if err != nil || shaA == "" {
		t.Fatalf("push A: %v", err)
	}

	// Worker B resumes the SAME task branch after failover (FR-07, FR-12).
	task.Branch = branchA
	task.LastCommitSHA = shaA
	gwB := &GitWorkspace{RepoURL: bare, WorkDir: filepath.Join(t.TempDir(), "ws-b")}
	wsB, branchB, err := gwB.Prepare(ctx, "codex-b", task)
	if err != nil {
		t.Fatalf("prepare B: %v", err)
	}
	if branchB != branchA {
		t.Fatalf("expected failover to preserve branch %s, got %s", branchA, branchB)
	}
	data, err := os.ReadFile(filepath.Join(wsB, "part1.txt"))
	if err != nil || string(data) != "from worker A\n" {
		t.Fatalf("worker B did not see worker A's committed file: %q err=%v", string(data), err)
	}
}
