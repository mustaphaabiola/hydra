package driver

import (
	"context"
	"os"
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

// Capabilities discovers supported execution and review capabilities for a CLI driver.
func Capabilities(kind string, disableNativeSubagent bool) []string {
	caps := []string{"fresh_thread", "read_only"}
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case "codex":
		caps = append(caps, "steer_ack")
		envDisabled := strings.EqualFold(strings.TrimSpace(os.Getenv("HYDRA_CODEX_NATIVE_SUBAGENT")), "0") ||
			strings.EqualFold(strings.TrimSpace(os.Getenv("HYDRA_CODEX_NATIVE_SUBAGENT")), "false")
		if !disableNativeSubagent && !envDisabled {
			caps = append(caps, "native_subagent")
		}
	}
	return caps
}

// TaskContext carries everything a driver needs to start or resume a task turn.
type TaskContext struct {
	TaskID             string
	Title              string
	Prompt             string
	StageKind          protocol.StageKind
	Branch             string
	BaseBranch         string
	LastCommitSHA      string
	PinnedSHA          string
	PRURL              string
	SessionID          string
	Model              string
	ReadOnly           bool
	ReviewMethod       string
	Attempt            int
	AcceptanceCriteria []string
	TestEvidence       string
	PendingSteers      []string
	TranscriptHistory  []protocol.TranscriptEntry // Transferred across provider handoff/fallback (excluded from review/audit)
	DiffSummary        string                     // Populated for review stages
}

// Event is a normalized signal/event emitted by a Driver to the Worker Listener (FR-11).
type Event struct {
	Signal           protocol.SignalType
	Message          string
	SessionID        string
	ThreadID         string
	ChildID          string
	Model            string
	ReviewMethod     string
	StructuredOutput string
	CostUSD          float64
	InputTokens      int64
	OutputTokens     int64
	RetryAfter       *time.Time
	Review           *protocol.ReviewResult
	Done             bool
	Err              error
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

// BuildPrompt formats the task prompt with stage-specific instructions (implement, review, audit, plan).
func BuildPrompt(tc TaskContext) string {
	var prompt string
	switch tc.StageKind {
	case protocol.StageAudit:
		sha := tc.PinnedSHA
		if sha == "" {
			sha = tc.BaseBranch
		}
		prompt = "You are running a strictly READ-ONLY whole-repository audit for Hydra task " + tc.TaskID + " (" + tc.Title + ").\n" +
			"Pinned repository revision: " + sha + " (base branch: " + tc.BaseBranch + ").\n" +
			"Rules:\n" +
			"- Inspect the entire repository tree in read-only mode.\n" +
			"- Do NOT modify files, create branches, create commits, push, merge, or deploy.\n" +
			"- Do NOT start nested goal loops.\n" +
			"- End your response with a single fenced JSON block matching this schema:\n" +
			"```json\n" +
			"{\"sha\":\"" + sha + "\",\"complete\":true,\"coverage\":\"full tree audited\",\"summary\":\"...\",\"no_material_issues\":false,\"findings\":[{\"id\":\"stable-id\",\"title\":\"...\",\"description\":\"...\",\"severity\":\"critical|high|medium|low\",\"confidence\":\"confirmed|uncertain\",\"file\":\"path/to/file\",\"target_files\":[\"path/to/file\"],\"evidence\":\"...\",\"fix_prompt\":\"...\",\"verify_command\":\"...\",\"introduced_regression\":false}],\"resolved_finding_ids\":[],\"rejected_finding_ids\":[]}\n" +
			"```\n\n" +
			"Audit instructions and brief:\n" + tc.Prompt

	case protocol.StagePlan:
		prompt = "You are running a bounded READ-ONLY planning/evaluation turn for Hydra task " + tc.TaskID + " (" + tc.Title + ").\n" +
			"Do NOT modify files, create branches, commit, push, or merge.\n" +
			"Propose bounded, reversible next steps or evaluate whether the objective completion criteria are satisfied.\n" +
			"End your response with a single fenced JSON block:\n" +
			"```json\n" +
			"{\"summary\":\"...\",\"complete\":false,\"blocker\":\"\",\"steps\":[{\"title\":\"...\",\"prompt\":\"...\",\"target_files\":[\"...\"],\"verify_command\":\"...\",\"acceptance_criteria\":[\"...\"]}]}\n" +
			"```\n\n" +
			tc.Prompt

	case protocol.StageReview:
		sha := tc.PinnedSHA
		if sha == "" {
			sha = tc.LastCommitSHA
		}
		prompt = "You are acting as an isolated READ-ONLY code reviewer for Hydra task " + tc.TaskID + " (" + tc.Title + ").\n" +
			"Review ONLY the pinned code at commit '" + sha + "' (branch '" + tc.Branch + "' against base '" + tc.BaseBranch + "').\n" +
			"Rules:\n" +
			"- Strictly READ-ONLY: do NOT modify files, commit, push, merge, or deploy.\n" +
			"- Judge independently from source, diff, acceptance criteria, and test evidence.\n" +
			"- End your response with a JSON block containing your verdict:\n" +
			"```json\n{\"verdict\": \"APPROVED\" | \"CHANGES_REQUESTED\", \"summary\": \"...\", \"comments\": [{\"file\": \"...\", \"line\": 1, \"comment\": \"...\"}]}\n```\n\n" +
			"Task specification:\n" + tc.Prompt
		if len(tc.AcceptanceCriteria) > 0 {
			prompt += "\n\nAcceptance criteria:\n"
			for _, c := range tc.AcceptanceCriteria {
				prompt += "- " + c + "\n"
			}
		}
		if tc.TestEvidence != "" {
			prompt += "\n\nTest evidence:\n" + tc.TestEvidence
		}
		if tc.DiffSummary != "" {
			prompt += "\n\nDiff summary:\n" + tc.DiffSummary
		}

	default:
		prompt = "Hydra Task " + tc.TaskID + ": " + tc.Title + "\n\n" + tc.Prompt
		if tc.Branch != "" {
			prompt += "\n\nWorkspace branch: " + tc.Branch + " (base: " + tc.BaseBranch + ")." +
				"\nMake your changes in this repository, run relevant tests, and commit your work on this branch."
		}
		if tc.LastCommitSHA != "" {
			prompt += "\nNote: Resuming from existing commit " + tc.LastCommitSHA + " on branch " + tc.Branch + "."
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
	}
	if len(tc.PendingSteers) > 0 {
		prompt += "\n\nAdditional steering instructions:\n"
		for _, s := range tc.PendingSteers {
			prompt += "- " + s + "\n"
		}
	}
	return prompt
}
