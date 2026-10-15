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
