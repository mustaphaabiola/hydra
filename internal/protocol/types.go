package protocol

// TaskState represents the deterministic lifecycle state of a task (FR-05).
type TaskState string

const (
	TaskStateQueued             TaskState = "QUEUED"
	TaskStateLeased             TaskState = "LEASED"
	TaskStateRunning            TaskState = "RUNNING"
	TaskStateCIPending          TaskState = "CI_PENDING"
	TaskStateReview             TaskState = "REVIEW"
	TaskStateAddressingFeedback TaskState = "ADDRESSING_FEEDBACK"
	TaskStateApproved           TaskState = "APPROVED"
	TaskStateMerged             TaskState = "MERGED"
	TaskStateFailed             TaskState = "FAILED"
	TaskStateCancelled          TaskState = "CANCELLED"
	TaskStateNeedsInput         TaskState = "NEEDS_INPUT"
)

// IsTerminal reports whether a task state is final.
func (s TaskState) IsTerminal() bool {
	return s == TaskStateMerged || s == TaskStateFailed || s == TaskStateCancelled
}

// ValidTransition checks deterministic state machine transitions (FR-05).
func ValidTransition(from, to TaskState) bool {
	if from == to {
		return true
	}
	// Cancellation, failure, and human-intervention escalation can happen from any non-terminal state.
	if !from.IsTerminal() && (to == TaskStateCancelled || to == TaskStateFailed || to == TaskStateNeedsInput) {
		return true
	}
	switch from {
	case TaskStateQueued:
		return to == TaskStateLeased
	case TaskStateLeased:
		return to == TaskStateRunning || to == TaskStateQueued ||
			to == TaskStateCIPending || to == TaskStateReview || to == TaskStateApproved
	case TaskStateRunning:
		return to == TaskStateCIPending || to == TaskStateReview || to == TaskStateApproved ||
			to == TaskStateNeedsInput || to == TaskStateQueued || to == TaskStateAddressingFeedback
	case TaskStateNeedsInput:
		return to == TaskStateRunning || to == TaskStateQueued
	case TaskStateCIPending:
		return to == TaskStateReview || to == TaskStateApproved || to == TaskStateMerged ||
			to == TaskStateAddressingFeedback || to == TaskStateRunning || to == TaskStateQueued
	case TaskStateReview:
		return to == TaskStateLeased || to == TaskStateRunning || to == TaskStateApproved ||
			to == TaskStateAddressingFeedback || to == TaskStateQueued
	case TaskStateAddressingFeedback:
		return to == TaskStateLeased || to == TaskStateRunning || to == TaskStateCIPending ||
			to == TaskStateQueued || to == TaskStateNeedsInput
	case TaskStateApproved:
		return to == TaskStateMerged || to == TaskStateAddressingFeedback || to == TaskStateQueued
	default:
		return false
	}
}

// WorkerStatus represents the availability state of a remote worker.
type WorkerStatus string

const (
	WorkerStatusOnline   WorkerStatus = "ONLINE"
	WorkerStatusBusy     WorkerStatus = "BUSY"
	WorkerStatusCooldown WorkerStatus = "COOLDOWN"
	WorkerStatusPaused   WorkerStatus = "PAUSED"
	WorkerStatusOffline  WorkerStatus = "OFFLINE"
)

// SignalType represents the 4 normalized worker signals (FR-11).
type SignalType string

const (
	SignalWorking    SignalType = "WORKING"
	SignalNeedsInput SignalType = "NEEDS_INPUT"
	SignalCooldown   SignalType = "COOLDOWN"
	SignalSubmitted  SignalType = "SUBMITTED"
)

// StageKind identifies the role of a pipeline stage (FR-08).
type StageKind string

const (
	StageImplement StageKind = "implement"
	StageReview    StageKind = "review"
	StageMerge     StageKind = "merge"
)

// PipelineStage defines one stage in a multi-stage task pipeline.
type PipelineStage struct {
	Kind         StageKind `json:"kind"`
	RequiredTags []string  `json:"required_tags,omitempty"`
	Prompt       string    `json:"prompt,omitempty"`
}

// ReviewVerdict represents structured output from a review stage (FR-19).
type ReviewVerdict string

const (
	VerdictApproved         ReviewVerdict = "APPROVED"
	VerdictChangesRequested ReviewVerdict = "CHANGES_REQUESTED"
)

// ReviewComment is a structured file/line review finding.
type ReviewComment struct {
	File    string `json:"file,omitempty"`
	Line    int    `json:"line,omitempty"`
	Comment string `json:"comment"`
}

// ReviewResult is returned by a reviewer worker upon completing a review stage.
type ReviewResult struct {
	Verdict  ReviewVerdict   `json:"verdict"`
	Summary  string          `json:"summary"`
	Comments []ReviewComment `json:"comments,omitempty"`
}
