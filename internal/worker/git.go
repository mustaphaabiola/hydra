package worker

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/mustaphaabiola/hydra/internal/protocol"
)

// GitWorkspace manages isolated per-task checkouts and branch-per-task pushing (FR-12).
type GitWorkspace struct {
	RepoURL string
	WorkDir string
}

func runGit(ctx context.Context, dir string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Run(); err != nil {
		return strings.TrimSpace(out.String()), fmt.Errorf("git %s: %w (%s)", strings.Join(args, " "), err, strings.TrimSpace(out.String()))
	}
	return strings.TrimSpace(out.String()), nil
}

// Prepare checks out the task's isolated branch `agent/<worker-id>/<task-id>` or resumes an existing task branch (FR-12).
// Uses task.RepoURL (or derives from task.Repo) so workers don't need a hardcoded repo at startup.
func (g *GitWorkspace) Prepare(ctx context.Context, workerID string, task *protocol.Task) (workspacePath string, branch string, err error) {
	repoURL := g.RepoURL
	if repoURL == "" {
		if task.RepoURL != "" {
			repoURL = task.RepoURL
		} else if task.Repo != "" {
			repoURL = "https://github.com/" + strings.Trim(task.Repo, "/") + ".git"
		}
	}
	if repoURL == "" {
		// Repo-less scratch task (e.g. Q&A, research, ping): run in an isolated scratch dir with no git clone/push.
		wsPath := filepath.Join(g.WorkDir, "scratch", task.ID)
		if err := os.MkdirAll(wsPath, 0o755); err != nil {
			return "", "", err
		}
		return wsPath, "", nil
	}

	repoSlug := "default"
	if task.Repo != "" {
		repoSlug = strings.ReplaceAll(strings.Trim(task.Repo, "/"), "/", "_")
	}
	baseDir := filepath.Join(g.WorkDir, repoSlug)
	if err := os.MkdirAll(baseDir, 0o755); err != nil {
		return "", "", err
	}

	wsPath := filepath.Join(baseDir, task.ID)
	if _, statErr := os.Stat(filepath.Join(wsPath, ".git")); statErr != nil {
		if _, err := runGit(ctx, baseDir, "clone", repoURL, wsPath); err != nil {
			return "", "", err
		}
		_, _ = runGit(ctx, wsPath, "config", "user.name", "hydra-"+workerID)
		_, _ = runGit(ctx, wsPath, "config", "user.email", workerID+"@hydra.local")
	} else {
		if _, err := runGit(ctx, wsPath, "fetch", "origin", "--prune"); err != nil {
			return "", "", err
		}
	}

	baseBranch := task.BaseBranch
	if baseBranch == "" {
		baseBranch = "main"
	}

	branch = task.Branch
	if branch == "" {
		branch = fmt.Sprintf("agent/%s/%s", workerID, task.ID)
	}

	// Check if branch already exists on origin (failover, feedback, or review stage).
	_, remoteErr := runGit(ctx, wsPath, "rev-parse", "--verify", "refs/remotes/origin/"+branch)
	if remoteErr == nil {
		if _, err := runGit(ctx, wsPath, "checkout", "-B", branch, "origin/"+branch); err != nil {
			return "", "", err
		}
	} else {
		// Create fresh branch from latest origin/<base_branch>.
		if _, err := runGit(ctx, wsPath, "checkout", "-B", branch, "origin/"+baseBranch); err != nil {
			// Fallback to local baseBranch if origin/<baseBranch> doesn't exist yet.
			if _, err2 := runGit(ctx, wsPath, "checkout", "-B", branch, baseBranch); err2 != nil {
				return "", "", err
			}
		}
	}

	return wsPath, branch, nil
}

// PrepareReadOnly checks out an isolated, clean detached HEAD at the exact pinned SHA
// (or branch tip for review) without creating a branch or allowing commits/pushes.
func (g *GitWorkspace) PrepareReadOnly(ctx context.Context, workerID string, task *protocol.Task) (string, error) {
	repoURL := g.RepoURL
	if repoURL == "" {
		if task.RepoURL != "" {
			repoURL = task.RepoURL
		} else if task.Repo != "" {
			repoURL = "https://github.com/" + strings.Trim(task.Repo, "/") + ".git"
		}
	}
	if repoURL == "" {
		wsPath := filepath.Join(g.WorkDir, "scratch-ro", task.ID)
		if err := os.MkdirAll(wsPath, 0o755); err != nil {
			return "", err
		}
		return wsPath, nil
	}

	repoSlug := "default"
	if task.Repo != "" {
		repoSlug = strings.ReplaceAll(strings.Trim(task.Repo, "/"), "/", "_")
	}
	baseDir := filepath.Join(g.WorkDir, repoSlug+"-ro")
	if err := os.MkdirAll(baseDir, 0o755); err != nil {
		return "", err
	}

	wsPath := filepath.Join(baseDir, task.ID)
	if _, statErr := os.Stat(filepath.Join(wsPath, ".git")); statErr != nil {
		if _, err := runGit(ctx, baseDir, "clone", repoURL, wsPath); err != nil {
			return "", err
		}
	} else {
		if _, err := runGit(ctx, wsPath, "fetch", "origin", "--prune"); err != nil {
			return "", err
		}
	}

	// Ensure clean working tree before checking out the pinned target SHA.
	_, _ = runGit(ctx, wsPath, "reset", "--hard")
	_, _ = runGit(ctx, wsPath, "clean", "-fd")

	baseBranch := task.BaseBranch
	if baseBranch == "" {
		baseBranch = "main"
	}

	targetRef := ""
	if task.PinnedSHA != "" {
		targetRef = task.PinnedSHA
	} else if task.LastCommitSHA != "" {
		targetRef = task.LastCommitSHA
	} else if task.Branch != "" {
		targetRef = "origin/" + task.Branch
	} else {
		targetRef = "origin/" + baseBranch
	}

	if _, err := runGit(ctx, wsPath, "checkout", "--detach", targetRef); err != nil {
		// Try fetching the specific ref or falling back to origin/baseBranch if ref isn't local yet.
		_, _ = runGit(ctx, wsPath, "fetch", "origin", targetRef)
		if _, err2 := runGit(ctx, wsPath, "checkout", "--detach", targetRef); err2 != nil {
			if task.Branch != "" {
				if _, err3 := runGit(ctx, wsPath, "checkout", "--detach", "origin/"+task.Branch); err3 == nil {
					return wsPath, nil
				}
			}
			return "", fmt.Errorf("checkout read-only ref %q: %w", targetRef, err2)
		}
	}
	return wsPath, nil
}

// DiffSummary returns a compact diff stat against origin/<baseBranch> for reviewer context.
func (g *GitWorkspace) DiffSummary(ctx context.Context, wsPath, baseBranch string) string {
	if baseBranch == "" {
		baseBranch = "main"
	}
	out, err := runGit(ctx, wsPath, "diff", "--stat", "origin/"+baseBranch+"...HEAD")
	if err != nil {
		return ""
	}
	return out
}

// ChangedFiles returns the list of files modified relative to origin/<baseBranch> (plus any dirty files).
func (g *GitWorkspace) ChangedFiles(ctx context.Context, wsPath, baseBranch string) []string {
	if wsPath == "" {
		return nil
	}
	if baseBranch == "" {
		baseBranch = "main"
	}
	seen := make(map[string]bool)
	var out []string
	addLines := func(raw string) {
		for _, line := range strings.Split(raw, "\n") {
			f := strings.TrimSpace(line)
			if f == "" || f == ".vibe" || strings.HasPrefix(f, ".vibe/") {
				continue
			}
			if !seen[f] {
				seen[f] = true
				out = append(out, f)
			}
		}
	}
	if diff, err := runGit(ctx, wsPath, "diff", "--name-only", "origin/"+baseBranch+"...HEAD"); err == nil {
		addLines(diff)
	}
	if dirty, err := runGit(ctx, wsPath, "diff", "--name-only"); err == nil {
		addLines(dirty)
	}
	if untracked, err := runGit(ctx, wsPath, "ls-files", "--others", "--exclude-standard"); err == nil {
		addLines(untracked)
	}
	return out
}

// CommitAndPush commits any dirty changes, pushes the branch to origin, and returns the verified commit SHA (FR-11, NFR-03).
func (g *GitWorkspace) CommitAndPush(ctx context.Context, wsPath, branch, commitMsg string) (string, error) {
	status, err := runGit(ctx, wsPath, "status", "--porcelain")
	if err != nil {
		return "", err
	}
	if status != "" {
		if _, err := runGit(ctx, wsPath, "add", "-A", "--", ".", ":!.vibe", ":!.vibe/**"); err != nil {
			// Fallback if older git or no tracked files matched pathspec exclusion.
			_, _ = runGit(ctx, wsPath, "add", "-A")
			_, _ = runGit(ctx, wsPath, "reset", "HEAD", "--", ".vibe")
		}
		staged, _ := runGit(ctx, wsPath, "diff", "--cached", "--name-only")
		if staged != "" {
			if commitMsg == "" {
				commitMsg = "hydra: checkpoint work"
			}
			if _, err := runGit(ctx, wsPath, "commit", "-m", commitMsg); err != nil {
				return "", err
			}
		}
	}

	sha, err := runGit(ctx, wsPath, "rev-parse", "HEAD")
	if err != nil {
		return "", err
	}
	if _, err := runGit(ctx, wsPath, "push", "-u", "origin", "HEAD:refs/heads/"+branch); err != nil {
		return "", err
	}
	return sha, nil
}
