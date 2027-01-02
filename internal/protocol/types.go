package protocol

import (
	"encoding/json"
	"time"
)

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
	StageAudit     StageKind = "audit"
	StagePlan      StageKind = "plan"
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

// Worker describes a registered remote worker listener (FR-04).
type Worker struct {
	ID               string       `json:"worker_id"`
	Hostname         string       `json:"hostname"`
	SupportedCLIs    []string     `json:"supported_clis"`
	Tags             []string     `json:"tags"`
	Model            string       `json:"model,omitempty"`
	Profile          string       `json:"profile,omitempty"`
	Version          string       `json:"version,omitempty"`
	SubscriptionTier string       `json:"subscription_tier,omitempty"`
	ProviderAccount  string       `json:"provider_account,omitempty"`
	MaxSlots         int          `json:"max_slots,omitempty"`
	Capabilities     []string     `json:"capabilities,omitempty"`
	MaxSpendUSD      float64      `json:"max_spend_usd,omitempty"`
	SpentUSD         float64      `json:"spent_usd,omitempty"`
	MaxTokens        int64        `json:"max_tokens,omitempty"`
	InputTokens      int64        `json:"input_tokens,omitempty"`
	OutputTokens     int64        `json:"output_tokens,omitempty"`
	CooldownCount    int          `json:"cooldown_count,omitempty"`
	TasksCompleted   int          `json:"tasks_completed,omitempty"`
	TasksFailed      int          `json:"tasks_failed,omitempty"`
	Status           WorkerStatus `json:"status"`
	CurrentTaskID    string       `json:"current_task_id,omitempty"`
	CooldownUntil    *time.Time   `json:"cooldown_until,omitempty"`
	LastHeartbeat    time.Time    `json:"last_heartbeat"`
	RegisteredAt     time.Time    `json:"registered_at"`
}

// Task describes an orchestrated unit of work managed by the Hub.
type Task struct {
	ID                    string          `json:"task_id"`
	Title                 string          `json:"title"`
	Prompt                string          `json:"prompt"`
	RequiredTags          []string        `json:"required_tags"`
	FallbackTags          [][]string      `json:"fallback_tags,omitempty"`
	FallbackIndex         int             `json:"fallback_index,omitempty"`
	Model                 string          `json:"model,omitempty"`
	Priority              int             `json:"priority,omitempty"`
	MaxRetries            int             `json:"max_retries,omitempty"`
	RetryCount            int             `json:"retry_count,omitempty"`
	MaxSpendUSD           float64         `json:"max_spend_usd,omitempty"`
	SpentUSD              float64         `json:"spent_usd,omitempty"`
	InputTokens           int64           `json:"input_tokens,omitempty"`
	OutputTokens          int64           `json:"output_tokens,omitempty"`
	BaseBranch            string          `json:"base_branch"`
	Repo                  string          `json:"repo,omitempty"`
	RepoURL               string          `json:"repo_url,omitempty"`
	Pipeline              []PipelineStage `json:"pipeline"`
	DependsOn             []string        `json:"depends_on,omitempty"`
	IntegrationOf         []string        `json:"integration_of,omitempty"`
	SourceIssue           int             `json:"source_issue,omitempty"`
	CurrentStage          int             `json:"current_stage"`
	State                 TaskState       `json:"state"`
	AssignedWorkerID      string          `json:"assigned_worker_id,omitempty"`
	ImplementedByWorkerID string          `json:"implemented_by_worker_id,omitempty"`
	ReviewedByWorkerID    string          `json:"reviewed_by_worker_id,omitempty"`
	ReviewedCommitSHA     string          `json:"reviewed_commit_sha,omitempty"`
	ReviewStatus          string          `json:"review_status,omitempty"`
	ReviewRounds          int             `json:"review_rounds,omitempty"`
	MaxReviewRounds       int             `json:"max_review_rounds,omitempty"`
	CIFixAttempts         int             `json:"ci_fix_attempts,omitempty"`
	MaxCIFixAttempts      int             `json:"max_ci_fix_attempts,omitempty"`
	LeaseExpiresAt        *time.Time      `json:"lease_expires_at,omitempty"`
	Branch                string          `json:"branch,omitempty"`
	LastCommitSHA         string          `json:"last_commit_sha,omitempty"`
	LastCheckpointSHA     string          `json:"last_checkpoint_sha,omitempty"`
	MergeCommitSHA        string          `json:"merge_commit_sha,omitempty"`
	TargetFiles           []string        `json:"target_files,omitempty"`
	ChangedFiles          []string        `json:"changed_files,omitempty"`
	VerifyCommand         string          `json:"verify_command,omitempty"`
	PRNumber              int             `json:"pr_number,omitempty"`
	PRURL                 string          `json:"pr_url,omitempty"`
	CIStatus              string          `json:"ci_status,omitempty"`
	DeploymentStatus      string          `json:"deployment_status,omitempty"`
	Summary               string          `json:"summary,omitempty"`
	LastError             string          `json:"last_error,omitempty"`
	SessionID             string          `json:"session_id,omitempty"`
	NeedsRebase           bool            `json:"needs_rebase,omitempty"`
	ObjectiveID           string          `json:"objective_id,omitempty"`
	ObjectiveRevision     int             `json:"objective_revision,omitempty"`
	Attempt               int             `json:"attempt,omitempty"`
	ReviewPolicy          string          `json:"review_policy,omitempty"`
	ReviewMethod          string          `json:"review_method,omitempty"`
	ReviewProvider        string          `json:"review_provider,omitempty"`
	ReviewModel           string          `json:"review_model,omitempty"`
	ReviewThreadID        string          `json:"review_thread_id,omitempty"`
	ReviewChildID         string          `json:"review_child_id,omitempty"`
	ReviewCrossProvider   bool            `json:"review_cross_provider,omitempty"`
	PinnedSHA             string          `json:"pinned_sha,omitempty"`
	ReadOnly              bool            `json:"read_only,omitempty"`
	AllowedReviewerID     string          `json:"allowed_reviewer_id,omitempty"`
	StructuredOutput      string          `json:"structured_output,omitempty"`
	TestEvidence          string          `json:"test_evidence,omitempty"`
	AcceptanceCriteria    []string        `json:"acceptance_criteria,omitempty"`
	CreatedAt             time.Time       `json:"created_at"`
	UpdatedAt             time.Time       `json:"updated_at"`
}

// ActiveStage returns the current pipeline stage if within bounds.
func (t *Task) ActiveStage() *PipelineStage {
	if len(t.Pipeline) == 0 || t.CurrentStage < 0 || t.CurrentStage >= len(t.Pipeline) {
		return nil
	}
	return &t.Pipeline[t.CurrentStage]
}

// ActiveRequiredTags returns the capability tags required for the task's current stage.
func (t *Task) ActiveRequiredTags() []string {
	if st := t.ActiveStage(); st != nil && len(st.RequiredTags) > 0 {
		return st.RequiredTags
	}
	return t.RequiredTags
}

// SteerMessage is a durable steer instruction queued in SQLite until ACKed (FR-20).
type SteerMessage struct {
	ID             int64      `json:"id"`
	TaskID         string     `json:"task_id"`
	TargetWorkerID string     `json:"target_worker_id,omitempty"`
	Sender         string     `json:"sender"`
	Message        string     `json:"message"`
	DeliveredAt    *time.Time `json:"delivered_at,omitempty"`
	AckedAt        *time.Time `json:"acked_at,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
}

// TaskEvent records durable audit history for a task.
type TaskEvent struct {
	ID        int64     `json:"id"`
	TaskID    string    `json:"task_id"`
	EventType string    `json:"event_type"`
	Actor     string    `json:"actor"`
	Payload   string    `json:"payload"`
	CreatedAt time.Time `json:"created_at"`
}

// --- API Request / Response DTOs ---

type RegisterWorkerRequest struct {
	WorkerID        string   `json:"worker_id"`
	Hostname        string   `json:"hostname"`
	SupportedCLIs   []string `json:"supported_clis"`
	Tags            []string `json:"tags"`
	Version         string   `json:"version,omitempty"`
	ProviderAccount string   `json:"provider_account,omitempty"`
	MaxSlots        int      `json:"max_slots,omitempty"`
	Capabilities    []string `json:"capabilities,omitempty"`
}

type HeartbeatRequest struct {
	WorkerID string       `json:"worker_id"`
	TaskID   string       `json:"task_id,omitempty"`
	Status   WorkerStatus `json:"status,omitempty"`
}

type HeartbeatResponse struct {
	OK             bool           `json:"ok"`
	LeaseExpiresAt *time.Time     `json:"lease_expires_at,omitempty"`
	PendingSteers  []SteerMessage `json:"pending_steers,omitempty"`
	CancelTask     bool           `json:"cancel_task,omitempty"`
}

type DispatchTaskRequest struct {
	Title            string          `json:"title"`
	Prompt           string          `json:"prompt"`
	RequiredTags     []string        `json:"required_tags,omitempty"`
	FallbackTags     [][]string      `json:"fallback_tags,omitempty"`
	Model            string          `json:"model,omitempty"`
	Priority         int             `json:"priority,omitempty"`
	MaxRetries       int             `json:"max_retries,omitempty"`
	MaxReviewRounds  int             `json:"max_review_rounds,omitempty"`
	MaxCIFixAttempts int             `json:"max_ci_fix_attempts,omitempty"`
	MaxSpendUSD      float64         `json:"max_spend_usd,omitempty"`
	BaseBranch       string          `json:"base_branch,omitempty"`
	Repo             string          `json:"repo,omitempty"`
	RepoURL          string          `json:"repo_url,omitempty"`
	Pipeline         []PipelineStage `json:"pipeline,omitempty"`
	DependsOn        []string        `json:"depends_on,omitempty"`
	TargetFiles      []string        `json:"target_files,omitempty"`
	VerifyCommand    string          `json:"verify_command,omitempty"`
	IntegrationOf      []string        `json:"integration_of,omitempty"`
	SourceIssue        int             `json:"source_issue,omitempty"`
	ObjectiveID        string          `json:"objective_id,omitempty"`
	ObjectiveRevision  int             `json:"objective_revision,omitempty"`
	ReviewPolicy       string          `json:"review_policy,omitempty"`
	PinnedSHA          string          `json:"pinned_sha,omitempty"`
	ReadOnly           bool            `json:"read_only,omitempty"`
	AcceptanceCriteria []string        `json:"acceptance_criteria,omitempty"`
}

// DAGTaskSpec defines one node in an atomic multi-task DAG dispatch.
type DAGTaskSpec struct {
	Ref           string          `json:"ref"` // local symbolic ID referenced by depends_on
	Title         string          `json:"title"`
	Prompt        string          `json:"prompt"`
	RequiredTags  []string        `json:"required_tags,omitempty"`
	BaseBranch    string          `json:"base_branch,omitempty"`
	Repo          string          `json:"repo,omitempty"`
	RepoURL       string          `json:"repo_url,omitempty"`
	Pipeline      []PipelineStage `json:"pipeline,omitempty"`
	DependsOn     []string        `json:"depends_on,omitempty"` // symbolic refs or existing task IDs
	TargetFiles   []string        `json:"target_files,omitempty"`
	VerifyCommand string          `json:"verify_command,omitempty"`
}

type DispatchDAGRequest struct {
	BaseBranch string        `json:"base_branch,omitempty"`
	Repo       string        `json:"repo,omitempty"`
	RepoURL    string        `json:"repo_url,omitempty"`
	Tasks      []DAGTaskSpec `json:"tasks"`
}

// RuntimeConfig holds mutable Hub defaults (switched live by the agent via MCP `set_repo` / `set_default_tags` / budget / fallback).
type RuntimeConfig struct {
	Repo             string   `json:"repo,omitempty"`
	RepoURL          string   `json:"repo_url,omitempty"`
	BaseBranch       string   `json:"base_branch,omitempty"`
	DefaultTags      []string `json:"default_tags"`
	DefaultModel     string   `json:"default_model,omitempty"`
	FallbackOrder    []string `json:"fallback_order,omitempty"`
	RoutingPolicy    string   `json:"routing_policy,omitempty"` // balanced, cheapest, highest_capacity
	MaxSpendUSD      float64  `json:"max_spend_usd,omitempty"`
	SpentUSD         float64  `json:"spent_usd,omitempty"`
	MaxTokens        int64    `json:"max_tokens,omitempty"`
	InputTokens      int64    `json:"input_tokens,omitempty"`
	OutputTokens     int64    `json:"output_tokens,omitempty"`
	IssueIntakeLabel string   `json:"issue_intake_label,omitempty"`
}

type DispatchDAGResponse struct {
	Tasks  []Task            `json:"tasks"`
	RefMap map[string]string `json:"ref_map"` // symbolic ref -> generated task_id
}

type ClaimTaskRequest struct {
	WorkerID string `json:"worker_id"`
}

type ClaimTaskResponse struct {
	Task          *Task             `json:"task,omitempty"`
	PendingSteers []SteerMessage    `json:"pending_steers,omitempty"`
	Transcript    []TranscriptEntry `json:"transcript,omitempty"`
	Model         string            `json:"model,omitempty"`
}

type WorkerSignalRequest struct {
	WorkerID         string        `json:"worker_id"`
	TaskID           string        `json:"task_id"`
	Signal           SignalType    `json:"signal"`
	Message          string        `json:"message,omitempty"`
	Branch           string        `json:"branch,omitempty"`
	CommitSHA        string        `json:"commit_sha,omitempty"`
	TestsRun         string        `json:"tests_run,omitempty"`
	SessionID        string        `json:"session_id,omitempty"`
	CostUSD          float64       `json:"cost_usd,omitempty"`
	InputTokens      int64         `json:"input_tokens,omitempty"`
	OutputTokens     int64         `json:"output_tokens,omitempty"`
	ChangedFiles     []string      `json:"changed_files,omitempty"`
	CheckpointReason string        `json:"checkpoint_reason,omitempty"`
	CheckpointError  string        `json:"checkpoint_error,omitempty"`
	Transient        bool          `json:"transient,omitempty"`
	Provider         string        `json:"provider,omitempty"`
	RetryAfter       *time.Time    `json:"retry_after,omitempty"`
	Review           *ReviewResult `json:"review,omitempty"`
	Failed           bool          `json:"failed,omitempty"`
	Attempt          int           `json:"attempt,omitempty"`
	Model            string        `json:"model,omitempty"`
	ThreadID         string        `json:"thread_id,omitempty"`
	ChildID          string        `json:"child_id,omitempty"`
	ReviewMethod     string        `json:"review_method,omitempty"`
	StructuredOutput string        `json:"structured_output,omitempty"`
}

type SteerTaskRequest struct {
	Sender  string `json:"sender,omitempty"`
	Message string `json:"message"`
}

type AckSteerRequest struct {
	WorkerID string `json:"worker_id"`
	SteerID  int64  `json:"steer_id"`
}

type ApproveMergeRequest struct {
	MergeMethod string `json:"merge_method,omitempty"` // squash, merge, rebase
	Force       bool   `json:"force,omitempty"`
}

type HandoffNoteRequest struct {
	Author string `json:"author"`
	Note   string `json:"note"`
}

// --- WebSocket Envelope (Hub <-> Worker) ---

type WSMessageType string

const (
	WSTypeSteer        WSMessageType = "steer"
	WSTypeCancel       WSMessageType = "cancel"
	WSTypeTaskAssigned WSMessageType = "task_assigned"
	WSTypeAckSteer     WSMessageType = "ack_steer"
	WSTypeHeartbeat    WSMessageType = "heartbeat"
	WSTypePing         WSMessageType = "ping"
	WSTypePong         WSMessageType = "pong"
	WSTypeWake         WSMessageType = "wake"
	WSTypeVibeMessage  WSMessageType = "vibe_message"
	WSTypeConfigUpdate WSMessageType = "config_update"
)

type WSEnvelope struct {
	Type    WSMessageType   `json:"type"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

// --- V2 Coordination, .vibe, Budgets, Workflows & Intervention ---

// FileReservation locks a file or directory path for a task/worker to prevent overlapping edits.
type FileReservation struct {
	Path      string    `json:"path"`
	WorkerID  string    `json:"worker_id"`
	TaskID    string    `json:"task_id"`
	ExpiresAt time.Time `json:"expires_at"`
	CreatedAt time.Time `json:"created_at"`
}

// PeerMessage is a direct or broadcast `.vibe` message between agents with confirmed consumption.
type PeerMessage struct {
	ID            int64      `json:"id"`
	From          string     `json:"from"`
	Source        string     `json:"source,omitempty"` // server-assigned origin: "worker", "mcp", "hub", "api"
	To            string     `json:"to"`               // worker_id or "*" for broadcast
	Topic         string     `json:"topic,omitempty"`
	ReplyToID     int64      `json:"reply_to_id,omitempty"`
	Body          string     `json:"body"`
	WakeRequested bool       `json:"wake_requested,omitempty"`
	Woken         bool       `json:"woken,omitempty"`
	CreatedAt     time.Time  `json:"created_at"`
	ConsumedAt    *time.Time `json:"consumed_at,omitempty"`
	ConsumedBy    string     `json:"consumed_by,omitempty"`
}

// WorkerEvent records a high-signal lifecycle or diagnostic event reported by a worker.
type WorkerEvent struct {
	ID        int64     `json:"id"`
	WorkerID  string    `json:"worker_id"`
	Kind      string    `json:"kind"`
	TaskID    string    `json:"task_id,omitempty"`
	Message   string    `json:"message"`
	CreatedAt time.Time `json:"created_at"`
}

type RecordWorkerEventRequest struct {
	Kind    string `json:"kind"`
	TaskID  string `json:"task_id,omitempty"`
	Message string `json:"message"`
}

// KnowledgeEntry is a persistent shared `.vibe/knowledge` note or ADR across all machines.
type KnowledgeEntry struct {
	Key        string    `json:"key"`
	Value      string    `json:"value"`
	Category   string    `json:"category,omitempty"` // decision, architecture, convention, gotcha, fact
	Status     string    `json:"status,omitempty"`   // PROPOSED, ACCEPTED, SUPERSEDED
	Tags       []string  `json:"tags,omitempty"`
	Rationale  string    `json:"rationale,omitempty"`
	Supersedes string    `json:"supersedes,omitempty"`
	TaskID     string    `json:"task_id,omitempty"`
	Repo       string    `json:"repo,omitempty"`
	Author     string    `json:"author"`
	UpdatedAt  time.Time `json:"updated_at"`
}

// TranscriptEntry stores normalized conversation turns for cross-provider history transfer & inspection.
type TranscriptEntry struct {
	ID        int64     `json:"id"`
	TaskID    string    `json:"task_id"`
	Provider  string    `json:"provider"`
	Role      string    `json:"role"` // "user", "assistant", "system", "steer"
	Content   string    `json:"content"`
	CreatedAt time.Time `json:"created_at"`
}

// WorkflowRule defines an event-driven automation rule.
type WorkflowRule struct {
	ID             int64     `json:"id"`
	Name           string    `json:"name"`
	EventType      string    `json:"event_type"` // e.g. DEPLOYMENT_FAILED, TASK_FAILED, COOLDOWN_REQUEUE, ISSUE_OPENED, NEEDS_INPUT
	TargetWorker   string    `json:"target_worker,omitempty"`
	TargetTags     []string  `json:"target_tags,omitempty"`
	Action         string    `json:"action"` // "dispatch_task", "send_message", "wake"
	PromptTemplate string    `json:"prompt_template,omitempty"`
	CreatedAt      time.Time `json:"created_at"`
}

type WorkerConfigUpdateRequest struct {
	Model            *string  `json:"model,omitempty"`
	Profile          *string  `json:"profile,omitempty"`
	SubscriptionTier *string  `json:"subscription_tier,omitempty"`
	Tags             []string `json:"tags,omitempty"`
	MaxSpendUSD      *float64 `json:"max_spend_usd,omitempty"`
	MaxTokens        *int64   `json:"max_tokens,omitempty"`
}

type ReserveFilesRequest struct {
	WorkerID   string   `json:"worker_id"`
	TaskID     string   `json:"task_id"`
	Paths      []string `json:"paths"`
	TTLSeconds int      `json:"ttl_seconds,omitempty"`
}

type SendPeerMessageRequest struct {
	From      string `json:"from"`
	Source    string `json:"-"` // set server-side from caller identity; never trusted from client JSON
	To        string `json:"to"`
	Topic     string `json:"topic,omitempty"`
	ReplyToID int64  `json:"reply_to_id,omitempty"`
	Body      string `json:"body"`
	Wake      bool   `json:"wake,omitempty"`
}

type AckPeerMessageRequest struct {
	Consumer string `json:"consumer"`
}

type PutKnowledgeRequest struct {
	Key        string   `json:"key"`
	Value      string   `json:"value"`
	Category   string   `json:"category,omitempty"`
	Status     string   `json:"status,omitempty"`
	Tags       []string `json:"tags,omitempty"`
	Rationale  string   `json:"rationale,omitempty"`
	Supersedes string   `json:"supersedes,omitempty"`
	TaskID     string   `json:"task_id,omitempty"`
	Repo       string   `json:"repo,omitempty"`
	Author     string   `json:"author,omitempty"`
}

// TaskCheckpoint records a durable git checkpoint for reliable failure recovery (Claw-style).
type TaskCheckpoint struct {
	ID           int64     `json:"id"`
	TaskID       string    `json:"task_id"`
	WorkerID     string    `json:"worker_id"`
	Provider     string    `json:"provider,omitempty"`
	Branch       string    `json:"branch,omitempty"`
	CommitSHA    string    `json:"commit_sha"`
	Reason       string    `json:"reason"` // cooldown, stall, crash, handoff, submitted, manual
	Summary      string    `json:"summary,omitempty"`
	ChangedFiles []string  `json:"changed_files,omitempty"`
	CreatedAt    time.Time `json:"created_at"`
}

// HandoffPacket is a provider-independent conversation & code handoff bundle.
type HandoffPacket struct {
	TaskID        string            `json:"task_id"`
	Title         string            `json:"title"`
	FromProvider  string            `json:"from_provider,omitempty"`
	FromWorkerID  string            `json:"from_worker_id,omitempty"`
	ToTags        []string          `json:"to_tags,omitempty"`
	ToModel       string            `json:"to_model,omitempty"`
	Branch        string            `json:"branch,omitempty"`
	CheckpointSHA string            `json:"checkpoint_sha,omitempty"`
	ChangedFiles  []string          `json:"changed_files,omitempty"`
	Summary       string            `json:"summary,omitempty"`
	Note          string            `json:"note,omitempty"`
	Transcript    []TranscriptEntry `json:"transcript"`
	Checkpoints   []TaskCheckpoint  `json:"checkpoints,omitempty"`
	CreatedAt     time.Time         `json:"created_at"`
}

type HandoffTaskRequest struct {
	TargetTags   []string `json:"target_tags,omitempty"`
	TargetModel  string   `json:"target_model,omitempty"`
	Note         string   `json:"note,omitempty"`
	FromProvider string   `json:"from_provider,omitempty"`
}

// FileCollision represents a detected overlap between active reservations or modified files across tasks.
type FileCollision struct {
	Path    string `json:"path"`
	Kind    string `json:"kind"` // reservation_overlap, concurrent_edit
	TaskA   string `json:"task_a"`
	WorkerA string `json:"worker_a,omitempty"`
	TaskB   string `json:"task_b"`
	WorkerB string `json:"worker_b,omitempty"`
	Detail  string `json:"detail"`
}

// RoutingRecommendRequest asks the Hub to score and recommend the best worker for a task.
type RoutingRecommendRequest struct {
	RequiredTags []string `json:"required_tags,omitempty"`
	Complexity   string   `json:"complexity,omitempty"` // low, medium, high
	Policy       string   `json:"policy,omitempty"`     // balanced, cheapest, highest_capacity
}

// RoutingRecommendation is one ranked worker candidate from the intelligent router.
type RoutingRecommendation struct {
	WorkerID          string       `json:"worker_id"`
	Score             float64      `json:"score"`
	Reason            string       `json:"reason"`
	Status            WorkerStatus `json:"status"`
	Model             string       `json:"model,omitempty"`
	SubscriptionTier  string       `json:"subscription_tier,omitempty"`
	Tags              []string     `json:"tags"`
	RemainingSpendUSD float64      `json:"remaining_spend_usd,omitempty"`
	RemainingTokens   int64        `json:"remaining_tokens,omitempty"`
}

// InboxItem represents a prioritized item in the human Intervention Inbox.
type InboxItem struct {
	TaskID           string    `json:"task_id"`
	Title            string    `json:"title"`
	Severity         string    `json:"severity"` // critical, high, medium
	Category         string    `json:"category"` // needs_input, failed, awaiting_merge, merge_conflict, file_collision, review_limit, ci_limit
	State            TaskState `json:"state"`
	Reason           string    `json:"reason"`
	AssignedWorkerID string    `json:"assigned_worker_id,omitempty"`
	PRURL            string    `json:"pr_url,omitempty"`
	SuggestedActions []string  `json:"suggested_actions"`
	UpdatedAt        time.Time `json:"updated_at"`
}

type IntegrateTasksRequest struct {
	Title        string   `json:"title"`
	TaskIDs      []string `json:"task_ids"`
	BaseBranch   string   `json:"base_branch,omitempty"`
	RequiredTags []string `json:"required_tags,omitempty"`
	TestCommand  string   `json:"test_command,omitempty"`
}

type InterveneTaskRequest struct {
	Action       string   `json:"action"` // "answer", "steer", "reassign", "approve", "retry"
	Message      string   `json:"message,omitempty"`
	ReassignTags []string `json:"reassign_tags,omitempty"`
	Model        string   `json:"model,omitempty"`
}

type IssueIntakeRequest struct {
	Number       int      `json:"number"`
	Title        string   `json:"title"`
	Body         string   `json:"body"`
	Labels       []string `json:"labels,omitempty"`
	Repo         string   `json:"repo,omitempty"`
	RequiredTags []string `json:"required_tags,omitempty"`
}
