package driver

import (
	"context"
	"os/exec"
	"strings"
	"time"

	"github.com/mustaphaabiola/hydra/internal/protocol"
)

// KnownCLIs lists the built-in agent CLI drivers in detection order.
var KnownCLIs = []string{"codex", "claude", "agy"}

// DetectInstalledCLIs returns all built-in agent CLIs currently available on PATH.
func DetectInstalledCLIs() []string {
	return DetectCLIs(exec.LookPath)
}

// DetectCLIs returns all KnownCLIs for which lookPath succeeds.
func DetectCLIs(lookPath func(string) (string, error)) []string {
	var found []string
	for _, cli := range KnownCLIs {
		if _, err := lookPath(cli); err == nil {
			found = append(found, cli)
		}
	}
	return found
}

// ResolveCLIs expands a CLI specification ("", "auto", a single CLI name, or a
// comma-separated list) into a deduplicated slice of CLI names.
func ResolveCLIs(spec string, lookPath func(string) (string, error)) []string {
	if lookPath == nil {
		lookPath = exec.LookPath
	}
	trimmed := strings.TrimSpace(spec)
	if trimmed == "" || strings.EqualFold(trimmed, "auto") {
		return DetectCLIs(lookPath)
	}
	seen := make(map[string]bool)
	var out []string
	add := func(name string) {
		if name == "" || seen[name] {
			return
		}
		seen[name] = true
		out = append(out, name)
	}
	for _, part := range strings.Split(trimmed, ",") {
		p := strings.ToLower(strings.TrimSpace(part))
		if p == "" {
			continue
		}
		if p == "auto" {
			for _, detected := range DetectCLIs(lookPath) {
				add(detected)
			}
			continue
		}
		add(p)
	}
	return out
}

// TaskContext carries everything a driver needs to start or resume a task turn.
type TaskContext struct {
	TaskID            string
	Title             string
	Prompt            string
	StageKind         protocol.StageKind
	Branch            string
	BaseBranch        string
	LastCommitSHA     string
	PRURL             string
	SessionID         string
	Model             string
	PendingSteers     []string
	TranscriptHistory []protocol.TranscriptEntry // Transferred across provider handoff/fallback
	DiffSummary       string                     // Populated for review stages
}

// Event is a normalized signal/event emitted by a Driver to the Worker Listener (FR-11).
type Event struct {
	Signal       protocol.SignalType
	Message      string
	SessionID    string
	CostUSD      float64
	InputTokens  int64
	OutputTokens int64
	RetryAfter   *time.Time
	Review       *protocol.ReviewResult
	Done         bool
	Err          error
}

// Driver is the uniform 4-method interface wrapping every local agent CLI (FR-09).
type Driver interface {
	Start(ctx context.Context, taskCtx TaskContext, workspacePath string) error
	Steer(ctx context.Context, message string) error
	Interrupt(ctx context.Context) error
	Resume(ctx context.Context, sessionID string) error

	// Events returns a channel of normalized driver events closed when the session ends.
	Events() <-chan Event
	// Wait blocks until the active turn/process finishes.
	Wait() error
}

// SteerAckDriver is optionally implemented by drivers whose Steer() call
// completes only after a synchronous protocol-level acknowledgement (e.g. Codex turn/steer RPC).
type SteerAckDriver interface {
	SteerAcknowledgedSynchronously() bool
}

// Factory constructs a Driver instance by CLI name ("codex", "claude", "agy", "generic").
type Factory func(binary string, extraArgs []string) Driver

// New creates a Driver for the requested CLI kind.
func New(kind, binary string, extraArgs []string) Driver {
	switch kind {
	case "codex":
		if binary == "" {
			binary = "codex"
		}
		return NewCodexDriver(binary, extraArgs)
	case "claude":
		if binary == "" {
			binary = "claude"
		}
		return NewClaudeDriver(binary, extraArgs)
	case "agy":
		if binary == "" {
			binary = "agy"
		}
		return NewAgyDriver(binary, extraArgs)
	default:
		return NewGenericDriver(binary, extraArgs)
	}
}

// BuildPrompt formats the task prompt with stage-specific instructions (implement vs review).
func BuildPrompt(tc TaskContext) string {
	var prompt string
	if tc.StageKind == protocol.StageReview {
		prompt = "You are acting as a code reviewer for Hydra task " + tc.TaskID + " (" + tc.Title + ").\n" +
			"Inspect the git diff against base branch '" + tc.BaseBranch + "' on branch '" + tc.Branch + "'.\n" +
			"Do NOT push commits. End your response with a JSON block containing your verdict:\n" +
			"```json\n{\"verdict\": \"APPROVED\" | \"CHANGES_REQUESTED\", \"summary\": \"...\", \"comments\": [{\"file\": \"...\", \"line\": 1, \"comment\": \"...\"}]}\n```\n\n" +
			"Original task prompt:\n" + tc.Prompt
		if tc.DiffSummary != "" {
			prompt += "\n\nDiff summary:\n" + tc.DiffSummary
		}
	} else {
		prompt = "Hydra Task " + tc.TaskID + ": " + tc.Title + "\n\n" + tc.Prompt
		if tc.Branch != "" {
			prompt += "\n\nWorkspace branch: " + tc.Branch + " (base: " + tc.BaseBranch + ")." +
				"\nMake your changes in this repository, run relevant tests, and commit your work on this branch."
		}
		if tc.LastCommitSHA != "" {
			prompt += "\nNote: Resuming from existing commit " + tc.LastCommitSHA + " on branch " + tc.Branch + "."
		}
	}
	if len(tc.TranscriptHistory) > 0 {
		prompt += "\n\nPrior conversation history (transferred across provider handoff):\n"
		for _, entry := range tc.TranscriptHistory {
			prov := entry.Provider
			if prov == "" {
				prov = "agent"
			}
			content := strings.TrimSpace(entry.Content)
			if len(content) > 1200 {
				content = content[:1200] + "..."
			}
			prompt += "[" + prov + "/" + entry.Role + "]: " + content + "\n"
		}
	}
	if len(tc.PendingSteers) > 0 {
		prompt += "\n\nAdditional steering instructions:\n"
		for _, s := range tc.PendingSteers {
			prompt += "- " + s + "\n"
		}
	}
	return prompt
}
