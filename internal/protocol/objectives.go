package protocol

import "time"

// ObjectiveState represents the durable lifecycle state of a Hub-owned objective.
type ObjectiveState string

const (
	ObjectiveStatePending      ObjectiveState = "PENDING"
	ObjectiveStateAuditing     ObjectiveState = "AUDITING"
	ObjectiveStatePlanning     ObjectiveState = "PLANNING"
	ObjectiveStateImplementing ObjectiveState = "IMPLEMENTING"
	ObjectiveStateVerifying    ObjectiveState = "VERIFYING"
	ObjectiveStateWaiting      ObjectiveState = "WAITING"
	ObjectiveStatePaused       ObjectiveState = "PAUSED"
	ObjectiveStateBlocked      ObjectiveState = "BLOCKED"
	ObjectiveStateCompleted    ObjectiveState = "COMPLETED"
	ObjectiveStateCancelled    ObjectiveState = "CANCELLED"
)

// IsTerminal reports whether an objective state is final.
func (s ObjectiveState) IsTerminal() bool {
	return s == ObjectiveStateCompleted || s == ObjectiveStateCancelled
}

// ReviewPolicy controls how Hydra selects a reviewer for tasks/audits.
type ReviewPolicy string

const (
	ReviewPolicyAdaptive         ReviewPolicy = "adaptive"
	ReviewPolicyDistinctWorker   ReviewPolicy = "distinct_worker"
	ReviewPolicyDistinctProvider ReviewPolicy = "distinct_provider"
	ReviewPolicyHumanApproval    ReviewPolicy = "human_approval"
)

// ReviewMethod records the exact runtime review topology chosen by the Hub.
type ReviewMethod string

const (
	ReviewMethodDistinctWorker     ReviewMethod = "distinct_worker"
	ReviewMethodNativeSubagent     ReviewMethod = "native_subagent"
	ReviewMethodFreshThread        ReviewMethod = "fresh_thread"
	ReviewMethodWaitingForReviewer ReviewMethod = "waiting_for_reviewer"
	ReviewMethodHumanApproval      ReviewMethod = "human_approval"
)

// MergePolicy controls whether the Hub may merge qualifying PRs automatically.
type MergePolicy string

const (
	MergePolicyPROnly    MergePolicy = "pr_only"
	MergePolicyAutoMerge MergePolicy = "auto_merge"
)

// ObjectiveProfile identifies a reusable execution strategy owned by the Hub.
type ObjectiveProfile string

const (
	ObjectiveProfileGeneral   ObjectiveProfile = "general"
	ObjectiveProfileStabilise ObjectiveProfile = "stabilise"
)

// FindingStatus classifies reconciled audit findings with stable IDs.
type FindingStatus string

const (
	FindingStatusConfirmed       FindingStatus = "confirmed"
	FindingStatusUncertain       FindingStatus = "uncertain"
	FindingStatusResolved        FindingStatus = "resolved"
	FindingStatusRejected        FindingStatus = "rejected"
	FindingStatusNewlyDiscovered FindingStatus = "newly_discovered"
	FindingStatusRegressed       FindingStatus = "regressed"
)

// DeploymentPolicy specifies optional post-merge deployment verification requirements.
type DeploymentPolicy struct {
	Required    bool     `json:"required,omitempty"`
	Provider    string   `json:"provider,omitempty"`    // e.g. "cloudflare", "github"
	Environment string   `json:"environment,omitempty"` // e.g. "production", "staging"
	WorkerName  string   `json:"worker_name,omitempty"` // Cloudflare Worker name
	SmokeURLs   []string `json:"smoke_urls,omitempty"`  // Read-only HTTP smoke check endpoints
}

// ObjectiveBudget bounds spend, tokens, tasks, audit cycles, retries, and no-progress loops.
type ObjectiveBudget struct {
	MaxSpendUSD          float64 `json:"max_spend_usd,omitempty"`
	SpentUSD             float64 `json:"spent_usd,omitempty"`
	MaxTokens            int64   `json:"max_tokens,omitempty"`
	InputTokens          int64   `json:"input_tokens,omitempty"`
	OutputTokens         int64   `json:"output_tokens,omitempty"`
	MaxTasks             int     `json:"max_tasks,omitempty"`
	TasksCreated         int     `json:"tasks_created,omitempty"`
	MaxAuditCycles       int     `json:"max_audit_cycles,omitempty"`
	AuditCycles          int     `json:"audit_cycles,omitempty"`
	MaxNoProgressCycles  int     `json:"max_no_progress_cycles,omitempty"`
	NoProgressCycles     int     `json:"no_progress_cycles,omitempty"`
	MaxRetriesPerFinding int     `json:"max_retries_per_finding,omitempty"`
	MaxConcurrentTasks   int     `json:"max_concurrent_tasks,omitempty"`
}

// Objective is a durable Hub-owned goal above ordinary Hydra tasks.
type Objective struct {
	ID                   string           `json:"objective_id"`
	RequestKey           string           `json:"request_key,omitempty"`
	Goal                 string           `json:"goal"`
	Profile              ObjectiveProfile `json:"profile"`
	Repo                 string           `json:"repo,omitempty"`
	RepoURL              string           `json:"repo_url,omitempty"`
	BaseBranch           string           `json:"base_branch"`
	PinnedBaseSHA        string           `json:"pinned_base_sha,omitempty"`
	Scope                []string         `json:"scope,omitempty"`
	CompletionCriteria   []string         `json:"completion_criteria,omitempty"`
	RequiredTags         []string         `json:"required_tags,omitempty"`
	BriefContent         string           `json:"brief_content,omitempty"`
	BriefDigest          string           `json:"brief_digest,omitempty"`
	BriefSource          string           `json:"brief_source,omitempty"`
	ReviewPolicy         ReviewPolicy     `json:"review_policy"`
	ReviewWaitSeconds    int              `json:"review_wait_seconds,omitempty"`
	MergePolicy          MergePolicy      `json:"merge_policy"`
	MergeMethod          string           `json:"merge_method,omitempty"`
	MandatoryChecks      []string         `json:"mandatory_checks,omitempty"`
	DeploymentPolicy     DeploymentPolicy `json:"deployment_policy,omitempty"`
	Budget               ObjectiveBudget  `json:"budget"`
	State                ObjectiveState   `json:"state"`
	Phase                string           `json:"phase"`
	Revision             int              `json:"revision"`
	WaitReason           string           `json:"wait_reason,omitempty"`
	Blocker              string           `json:"blocker,omitempty"`
	NextAction           string           `json:"next_action,omitempty"`
	ActiveTaskIDs        []string         `json:"active_task_ids,omitempty"`
	ChildTaskIDs         []string         `json:"child_task_ids,omitempty"`
	CleanAuditCount      int              `json:"clean_audit_count,omitempty"`
	CleanAuditSHA        string           `json:"clean_audit_sha,omitempty"`
	LastAuditSHA         string           `json:"last_audit_sha,omitempty"`
	RecoverySuspended    bool             `json:"recovery_suspended,omitempty"`
	SteerNotes           []string         `json:"steer_notes,omitempty"`
	LastMergeSHA         string           `json:"last_merge_sha,omitempty"`
	LastDeploymentStatus string           `json:"last_deployment_status,omitempty"`
	CreatedAt            time.Time        `json:"created_at"`
	UpdatedAt            time.Time        `json:"updated_at"`
}

// ObjectiveFinding tracks one defect or issue reconciled across audit cycles.
type ObjectiveFinding struct {
	ID                   string        `json:"finding_id"`
	ObjectiveID          string        `json:"objective_id"`
	Title                string        `json:"title"`
	Description          string        `json:"description,omitempty"`
	Severity             string        `json:"severity"` // critical, high, medium, low
	Status               FindingStatus `json:"status"`
	File                 string        `json:"file,omitempty"`
	TargetFiles          []string      `json:"target_files,omitempty"`
	Evidence             string        `json:"evidence,omitempty"`
	FirstSeenSHA         string        `json:"first_seen_sha,omitempty"`
	LastSeenSHA          string        `json:"last_seen_sha,omitempty"`
	TaskID               string        `json:"task_id,omitempty"`
	Attempts             int           `json:"attempts,omitempty"`
	IntroducedRegression bool          `json:"introduced_regression,omitempty"`
	CreatedAt            time.Time     `json:"created_at"`
	UpdatedAt            time.Time     `json:"updated_at"`
}

// ObjectiveAudit records a complete read-only whole-repo audit against a pinned SHA.
type ObjectiveAudit struct {
	ID            int64        `json:"id"`
	ObjectiveID   string       `json:"objective_id"`
	TaskID        string       `json:"task_id"`
	SHA           string       `json:"sha"`
	Complete      bool         `json:"complete"`
	Clean         bool         `json:"clean"`
	Coverage      string       `json:"coverage,omitempty"`
	Summary       string       `json:"summary,omitempty"`
	WorkerID      string       `json:"worker_id,omitempty"`
	Provider      string       `json:"provider,omitempty"`
	Model         string       `json:"model,omitempty"`
	ReviewMethod  ReviewMethod `json:"review_method,omitempty"`
	ThreadID      string       `json:"thread_id,omitempty"`
	ChildID       string       `json:"child_id,omitempty"`
	Attempt       int          `json:"attempt,omitempty"`
	CrossProvider bool         `json:"cross_provider,omitempty"`
	FindingCount  int          `json:"finding_count,omitempty"`
	CreatedAt     time.Time    `json:"created_at"`
}

// ObjectiveEvent records durable audit history for an objective.
type ObjectiveEvent struct {
	ID          int64     `json:"id"`
	ObjectiveID string    `json:"objective_id"`
	Revision    int       `json:"revision"`
	EventType   string    `json:"event_type"`
	Actor       string    `json:"actor"`
	Payload     string    `json:"payload"`
	CreatedAt   time.Time `json:"created_at"`
}

// StructuredAuditReport is the JSON contract returned by StageAudit workers to the Hub.
type StructuredAuditReport struct {
	SHA                  string                 `json:"sha,omitempty"`
	Complete             bool                   `json:"complete"`
	Coverage             string                 `json:"coverage,omitempty"`
	Summary              string                 `json:"summary"`
	Findings             []AuditFindingProposal `json:"findings,omitempty"`
	ResolvedFindingIDs   []string               `json:"resolved_finding_ids,omitempty"`
	RejectedFindingIDs   []string               `json:"rejected_finding_ids,omitempty"`
	NoMaterialIssues     bool                   `json:"no_material_issues"`
}

// AuditFindingProposal is one finding proposed by an audit worker.
type AuditFindingProposal struct {
	ID                   string   `json:"id"`
	Title                string   `json:"title"`
	Description          string   `json:"description,omitempty"`
	Severity             string   `json:"severity"` // critical, high, medium, low
	Confidence           string   `json:"confidence,omitempty"` // confirmed, uncertain
	File                 string   `json:"file,omitempty"`
	TargetFiles          []string `json:"target_files,omitempty"`
	Evidence             string   `json:"evidence,omitempty"`
	FixPrompt            string   `json:"fix_prompt,omitempty"`
	VerifyCommand        string   `json:"verify_command,omitempty"`
	IntroducedRegression bool     `json:"introduced_regression,omitempty"`
}

// StructuredPlanResult is the JSON contract returned by StagePlan workers for general objectives.
type StructuredPlanResult struct {
	Summary     string             `json:"summary"`
	Complete    bool               `json:"complete"`
	Blocker     string             `json:"blocker,omitempty"`
	Steps       []PlannedTaskStep  `json:"steps,omitempty"`
}

// PlannedTaskStep is a bounded task proposed by a planning worker.
type PlannedTaskStep struct {
	Title              string   `json:"title"`
	Prompt             string   `json:"prompt"`
	TargetFiles        []string `json:"target_files,omitempty"`
	VerifyCommand      string   `json:"verify_command,omitempty"`
	AcceptanceCriteria []string `json:"acceptance_criteria,omitempty"`
}

// CreateObjectiveRequest submits a new durable objective (or performs a read-only dry run).
type CreateObjectiveRequest struct {
	RequestKey         string           `json:"request_key,omitempty"`
	Goal               string           `json:"goal"`
	Profile            ObjectiveProfile `json:"profile,omitempty"`
	Repo               string           `json:"repo,omitempty"`
	RepoURL            string           `json:"repo_url,omitempty"`
	BaseBranch         string           `json:"base_branch,omitempty"`
	Scope              []string         `json:"scope,omitempty"`
	CompletionCriteria []string         `json:"completion_criteria,omitempty"`
	RequiredTags       []string         `json:"required_tags,omitempty"`
	BriefContent       string           `json:"brief_content,omitempty"`
	BriefSource        string           `json:"brief_source,omitempty"`
	ReviewPolicy       ReviewPolicy     `json:"review_policy,omitempty"`
	ReviewWaitSeconds  int              `json:"review_wait_seconds,omitempty"`
	AutoMerge          bool             `json:"auto_merge,omitempty"`
	MergePolicy        MergePolicy      `json:"merge_policy,omitempty"`
	MergeMethod        string           `json:"merge_method,omitempty"`
	MandatoryChecks    []string         `json:"mandatory_checks,omitempty"`
	DeploymentPolicy   DeploymentPolicy `json:"deployment_policy,omitempty"`
	Budget             ObjectiveBudget  `json:"budget,omitempty"`
	DryRun             bool             `json:"dry_run,omitempty"`
}

// SteerObjectiveRequest adds operator guidance and increments the objective revision.
type SteerObjectiveRequest struct {
	Sender  string `json:"sender,omitempty"`
	Message string `json:"message"`
}

// ObjectiveTopologySummary describes the resolved execution/review topology.
type ObjectiveTopologySummary struct {
	RegisteredWorkers  int          `json:"registered_workers"`
	EligibleWorkers    int          `json:"eligible_workers"`
	Providers          []string     `json:"providers"`
	TotalSlots         int          `json:"total_slots"`
	SelectedReviewPath ReviewMethod `json:"selected_review_path"`
	FallbackPath       ReviewMethod `json:"fallback_path,omitempty"`
	NativeSubagentOK   bool         `json:"native_subagent_supported"`
	Notes              []string     `json:"notes,omitempty"`
}

// ObjectiveDryRunResponse is returned when dry_run=true without mutating SQLite.
type ObjectiveDryRunResponse struct {
	DryRun           bool                     `json:"dry_run"`
	Profile          ObjectiveProfile         `json:"profile"`
	Repo             string                   `json:"repo"`
	BaseBranch       string                   `json:"base_branch"`
	BriefDigest      string                   `json:"brief_digest,omitempty"`
	ReviewPolicy     ReviewPolicy             `json:"review_policy"`
	MergePolicy      MergePolicy              `json:"merge_policy"`
	MandatoryChecks  []string                 `json:"mandatory_checks,omitempty"`
	DeploymentPolicy DeploymentPolicy         `json:"deployment_policy,omitempty"`
	Budget           ObjectiveBudget          `json:"budget"`
	Topology         ObjectiveTopologySummary `json:"topology"`
	Warnings         []string                 `json:"warnings,omitempty"`
}

// ObjectiveStatusResponse aggregates an objective with its findings, audits, child tasks, and topology.
type ObjectiveStatusResponse struct {
	Objective *Objective               `json:"objective"`
	Findings  []ObjectiveFinding       `json:"findings"`
	Audits    []ObjectiveAudit         `json:"audits"`
	Tasks     []Task                   `json:"tasks"`
	Topology  ObjectiveTopologySummary `json:"topology"`
}
