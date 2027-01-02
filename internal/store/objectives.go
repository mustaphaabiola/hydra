package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/mustaphaabiola/hydra/internal/protocol"
)

func (s *Store) migrateObjectives() error {
	schema := `
CREATE TABLE IF NOT EXISTS objectives (
	objective_id TEXT PRIMARY KEY,
	request_key TEXT NOT NULL DEFAULT '',
	goal TEXT NOT NULL,
	profile TEXT NOT NULL DEFAULT 'general',
	repo TEXT NOT NULL DEFAULT '',
	repo_url TEXT NOT NULL DEFAULT '',
	base_branch TEXT NOT NULL DEFAULT 'main',
	pinned_base_sha TEXT NOT NULL DEFAULT '',
	scope TEXT NOT NULL DEFAULT '[]',
	completion_criteria TEXT NOT NULL DEFAULT '[]',
	required_tags TEXT NOT NULL DEFAULT '[]',
	brief_content TEXT NOT NULL DEFAULT '',
	brief_digest TEXT NOT NULL DEFAULT '',
	brief_source TEXT NOT NULL DEFAULT '',
	review_policy TEXT NOT NULL DEFAULT 'adaptive',
	review_wait_seconds INTEGER NOT NULL DEFAULT 30,
	merge_policy TEXT NOT NULL DEFAULT 'pr_only',
	merge_method TEXT NOT NULL DEFAULT 'squash',
	mandatory_checks TEXT NOT NULL DEFAULT '[]',
	deployment_policy TEXT NOT NULL DEFAULT '{}',
	budget TEXT NOT NULL DEFAULT '{}',
	state TEXT NOT NULL DEFAULT 'PENDING',
	phase TEXT NOT NULL DEFAULT 'init',
	revision INTEGER NOT NULL DEFAULT 1,
	wait_reason TEXT NOT NULL DEFAULT '',
	blocker TEXT NOT NULL DEFAULT '',
	next_action TEXT NOT NULL DEFAULT '',
	active_task_ids TEXT NOT NULL DEFAULT '[]',
	child_task_ids TEXT NOT NULL DEFAULT '[]',
	clean_audit_count INTEGER NOT NULL DEFAULT 0,
	clean_audit_sha TEXT NOT NULL DEFAULT '',
	last_audit_sha TEXT NOT NULL DEFAULT '',
	recovery_suspended INTEGER NOT NULL DEFAULT 0,
	steer_notes TEXT NOT NULL DEFAULT '[]',
	last_merge_sha TEXT NOT NULL DEFAULT '',
	last_deployment_status TEXT NOT NULL DEFAULT '',
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS objective_findings (
	finding_id TEXT NOT NULL,
	objective_id TEXT NOT NULL,
	title TEXT NOT NULL,
	description TEXT NOT NULL DEFAULT '',
	severity TEXT NOT NULL DEFAULT 'medium',
	status TEXT NOT NULL DEFAULT 'confirmed',
	file TEXT NOT NULL DEFAULT '',
	target_files TEXT NOT NULL DEFAULT '[]',
	evidence TEXT NOT NULL DEFAULT '',
	first_seen_sha TEXT NOT NULL DEFAULT '',
	last_seen_sha TEXT NOT NULL DEFAULT '',
	task_id TEXT NOT NULL DEFAULT '',
	attempts INTEGER NOT NULL DEFAULT 0,
	introduced_regression INTEGER NOT NULL DEFAULT 0,
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL,
	PRIMARY KEY (objective_id, finding_id)
);

CREATE TABLE IF NOT EXISTS objective_audits (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	objective_id TEXT NOT NULL,
	task_id TEXT NOT NULL DEFAULT '',
	sha TEXT NOT NULL,
	complete INTEGER NOT NULL DEFAULT 0,
	clean INTEGER NOT NULL DEFAULT 0,
	coverage TEXT NOT NULL DEFAULT '',
	summary TEXT NOT NULL DEFAULT '',
	worker_id TEXT NOT NULL DEFAULT '',
	provider TEXT NOT NULL DEFAULT '',
	model TEXT NOT NULL DEFAULT '',
	review_method TEXT NOT NULL DEFAULT '',
	thread_id TEXT NOT NULL DEFAULT '',
	child_id TEXT NOT NULL DEFAULT '',
	attempt INTEGER NOT NULL DEFAULT 0,
	cross_provider INTEGER NOT NULL DEFAULT 0,
	finding_count INTEGER NOT NULL DEFAULT 0,
	created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS objective_events (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	objective_id TEXT NOT NULL,
	revision INTEGER NOT NULL DEFAULT 1,
	event_type TEXT NOT NULL,
	actor TEXT NOT NULL,
	payload TEXT NOT NULL,
	created_at TEXT NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_objectives_request_key ON objectives(request_key) WHERE request_key != '';
CREATE INDEX IF NOT EXISTS idx_objectives_state ON objectives(state);
CREATE INDEX IF NOT EXISTS idx_obj_findings_obj ON objective_findings(objective_id);
CREATE INDEX IF NOT EXISTS idx_obj_audits_obj ON objective_audits(objective_id, id);
CREATE INDEX IF NOT EXISTS idx_obj_events_obj ON objective_events(objective_id, id);
`
	if _, err := s.db.Exec(schema); err != nil {
		return err
	}

	// Additive columns on tasks and workers for durable objectives, attempt fencing, and isolated review.
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN objective_id TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN objective_revision INTEGER NOT NULL DEFAULT 0`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN attempt INTEGER NOT NULL DEFAULT 0`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN review_policy TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN review_method TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN review_provider TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN review_model TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN review_thread_id TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN review_child_id TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN review_cross_provider INTEGER NOT NULL DEFAULT 0`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN pinned_sha TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN read_only INTEGER NOT NULL DEFAULT 0`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN allowed_reviewer_id TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN structured_output TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN test_evidence TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN acceptance_criteria TEXT NOT NULL DEFAULT '[]'`)

	_, _ = s.db.Exec(`ALTER TABLE workers ADD COLUMN provider_account TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE workers ADD COLUMN max_slots INTEGER NOT NULL DEFAULT 1`)
	_, _ = s.db.Exec(`ALTER TABLE workers ADD COLUMN capabilities TEXT NOT NULL DEFAULT '[]'`)

	_, _ = s.db.Exec(`CREATE INDEX IF NOT EXISTS idx_tasks_objective ON tasks(objective_id)`)
	return nil
}

func (s *Store) newObjectiveID() string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return "obj-" + hex.EncodeToString(b[:])
}

// DigestBrief computes the canonical SHA-256 hex digest of a brief.
func DigestBrief(content string) string {
	if content == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(content))
	return "sha256:" + hex.EncodeToString(sum[:])
}

const objectiveSelectCols = `objective_id, request_key, goal, profile, repo, repo_url, base_branch, pinned_base_sha,
	scope, completion_criteria, required_tags, brief_content, brief_digest, brief_source,
	review_policy, review_wait_seconds, merge_policy, merge_method, mandatory_checks,
	deployment_policy, budget, state, phase, revision, wait_reason, blocker, next_action,
	active_task_ids, child_task_ids, clean_audit_count, clean_audit_sha, last_audit_sha,
	recovery_suspended, steer_notes, last_merge_sha, last_deployment_status, created_at, updated_at`

func scanObjective(row scannable) (*protocol.Objective, error) {
	var (
		o                   protocol.Objective
		profile             string
		scopeJSON           string
		criteriaJSON        string
		tagsJSON            string
		revPolicy           string
		mergePolicy         string
		checksJSON          string
		deployJSON          string
		budgetJSON          string
		state               string
		activeJSON          string
		childJSON           string
		recoverySuspended   int
		steerJSON           string
		createdAt           string
		updatedAt           string
	)
	if err := row.Scan(
		&o.ID, &o.RequestKey, &o.Goal, &profile, &o.Repo, &o.RepoURL, &o.BaseBranch, &o.PinnedBaseSHA,
		&scopeJSON, &criteriaJSON, &tagsJSON, &o.BriefContent, &o.BriefDigest, &o.BriefSource,
		&revPolicy, &o.ReviewWaitSeconds, &mergePolicy, &o.MergeMethod, &checksJSON,
		&deployJSON, &budgetJSON, &state, &o.Phase, &o.Revision, &o.WaitReason, &o.Blocker, &o.NextAction,
		&activeJSON, &childJSON, &o.CleanAuditCount, &o.CleanAuditSHA, &o.LastAuditSHA,
		&recoverySuspended, &steerJSON, &o.LastMergeSHA, &o.LastDeploymentStatus, &createdAt, &updatedAt,
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	o.Profile = protocol.ObjectiveProfile(profile)
	o.ReviewPolicy = protocol.ReviewPolicy(revPolicy)
	o.MergePolicy = protocol.MergePolicy(mergePolicy)
	o.State = protocol.ObjectiveState(state)
	o.RecoverySuspended = recoverySuspended != 0
	_ = json.Unmarshal([]byte(scopeJSON), &o.Scope)
	_ = json.Unmarshal([]byte(criteriaJSON), &o.CompletionCriteria)
	_ = json.Unmarshal([]byte(tagsJSON), &o.RequiredTags)
	_ = json.Unmarshal([]byte(checksJSON), &o.MandatoryChecks)
	_ = json.Unmarshal([]byte(deployJSON), &o.DeploymentPolicy)
	_ = json.Unmarshal([]byte(budgetJSON), &o.Budget)
	_ = json.Unmarshal([]byte(activeJSON), &o.ActiveTaskIDs)
	_ = json.Unmarshal([]byte(childJSON), &o.ChildTaskIDs)
	_ = json.Unmarshal([]byte(steerJSON), &o.SteerNotes)
	o.CreatedAt = parseTime(createdAt)
	o.UpdatedAt = parseTime(updatedAt)
	return &o, nil
}

// CreateObjective durably persists a new objective in SQLite.
// If req.RequestKey matches an existing objective, it returns that objective with created=false.
func (s *Store) CreateObjective(ctx context.Context, req protocol.CreateObjectiveRequest) (*protocol.Objective, bool, error) {
	if strings.TrimSpace(req.Goal) == "" {
		return nil, false, errors.New("goal is required")
	}
	reqKey := strings.TrimSpace(req.RequestKey)
	if reqKey != "" {
		if existing, err := s.GetObjectiveByRequestKey(ctx, reqKey); err == nil {
			return existing, false, nil
		}
	}

	profile := req.Profile
	if profile == "" {
		profile = protocol.ObjectiveProfileGeneral
	}
	if profile != protocol.ObjectiveProfileGeneral && profile != protocol.ObjectiveProfileStabilise {
		return nil, false, fmt.Errorf("unsupported profile %q (expected general or stabilise)", profile)
	}

	reviewPolicy := req.ReviewPolicy
	if reviewPolicy == "" {
		reviewPolicy = protocol.ReviewPolicyAdaptive
	}
	switch reviewPolicy {
	case protocol.ReviewPolicyAdaptive, protocol.ReviewPolicyDistinctWorker, protocol.ReviewPolicyDistinctProvider, protocol.ReviewPolicyHumanApproval:
	default:
		return nil, false, fmt.Errorf("unsupported review_policy %q", reviewPolicy)
	}

	mergePolicy := req.MergePolicy
	if mergePolicy == "" {
		if req.AutoMerge {
			mergePolicy = protocol.MergePolicyAutoMerge
		} else {
			mergePolicy = protocol.MergePolicyPROnly
		}
	}
	if mergePolicy != protocol.MergePolicyPROnly && mergePolicy != protocol.MergePolicyAutoMerge {
		return nil, false, fmt.Errorf("unsupported merge_policy %q", mergePolicy)
	}

	mergeMethod := strings.TrimSpace(req.MergeMethod)
	if mergeMethod == "" {
		mergeMethod = "squash"
	}
	baseBranch := strings.TrimSpace(req.BaseBranch)
	if baseBranch == "" {
		baseBranch = "main"
	}
	reviewWaitSec := req.ReviewWaitSeconds
	if reviewWaitSec <= 0 {
		reviewWaitSec = 30
	}

	budget := req.Budget
	if budget.MaxTasks <= 0 {
		budget.MaxTasks = 20
	}
	if budget.MaxAuditCycles <= 0 {
		budget.MaxAuditCycles = 10
	}
	if budget.MaxNoProgressCycles <= 0 {
		budget.MaxNoProgressCycles = 3
	}
	if budget.MaxRetriesPerFinding <= 0 {
		budget.MaxRetriesPerFinding = 3
	}
	if budget.MaxConcurrentTasks <= 0 {
		budget.MaxConcurrentTasks = 2
	}

	scope := req.Scope
	if scope == nil {
		scope = []string{}
	}
	criteria := req.CompletionCriteria
	if criteria == nil {
		criteria = []string{}
	}
	tags := req.RequiredTags
	if tags == nil {
		tags = []string{}
	}
	checks := req.MandatoryChecks
	if checks == nil {
		checks = []string{}
	}
	briefDigest := DigestBrief(req.BriefContent)

	now := s.now()
	id := s.newObjectiveID()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = tx.Rollback() }()

	if reqKey != "" {
		if existing, err := scanObjective(tx.QueryRowContext(ctx, `SELECT `+objectiveSelectCols+` FROM objectives WHERE request_key = ?`, reqKey)); err == nil {
			return existing, false, nil
		}
	}

	_, err = tx.ExecContext(ctx, `
INSERT INTO objectives (
	objective_id, request_key, goal, profile, repo, repo_url, base_branch, pinned_base_sha,
	scope, completion_criteria, required_tags, brief_content, brief_digest, brief_source,
	review_policy, review_wait_seconds, merge_policy, merge_method, mandatory_checks,
	deployment_policy, budget, state, phase, revision, wait_reason, blocker, next_action,
	active_task_ids, child_task_ids, clean_audit_count, clean_audit_sha, last_audit_sha,
	recovery_suspended, steer_notes, last_merge_sha, last_deployment_status, created_at, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, '', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'init', 1, '', '', 'pin_base_and_start', '[]', '[]', 0, '', '', 0, '[]', '', '', ?, ?)`,
		id, reqKey, strings.TrimSpace(req.Goal), string(profile), strings.TrimSpace(req.Repo), strings.TrimSpace(req.RepoURL), baseBranch,
		mustJSON(scope), mustJSON(criteria), mustJSON(tags), req.BriefContent, briefDigest, strings.TrimSpace(req.BriefSource),
		string(reviewPolicy), reviewWaitSec, string(mergePolicy), mergeMethod, mustJSON(checks),
		mustJSON(req.DeploymentPolicy), mustJSON(budget), string(protocol.ObjectiveStatePending), formatTime(now), formatTime(now),
	)
	if err != nil {
		return nil, false, err
	}

	_, _ = tx.ExecContext(ctx, `
INSERT INTO objective_events (objective_id, revision, event_type, actor, payload, created_at)
VALUES (?, 1, 'OBJECTIVE_CREATED', 'commander', ?, ?)`,
		id, mustJSON(map[string]any{
			"profile":       profile,
			"review_policy": reviewPolicy,
			"merge_policy":  mergePolicy,
			"brief_digest":  briefDigest,
			"repo":          req.Repo,
			"base_branch":   baseBranch,
		}), formatTime(now))

	if err := tx.Commit(); err != nil {
		return nil, false, err
	}
	obj, err := s.GetObjective(ctx, id)
	return obj, true, err
}

func (s *Store) GetObjective(ctx context.Context, id string) (*protocol.Objective, error) {
	return scanObjective(s.db.QueryRowContext(ctx, `SELECT `+objectiveSelectCols+` FROM objectives WHERE objective_id = ?`, id))
}

func (s *Store) GetObjectiveByRequestKey(ctx context.Context, key string) (*protocol.Objective, error) {
	return scanObjective(s.db.QueryRowContext(ctx, `SELECT `+objectiveSelectCols+` FROM objectives WHERE request_key = ?`, key))
}

func (s *Store) ListObjectives(ctx context.Context) ([]protocol.Objective, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+objectiveSelectCols+` FROM objectives ORDER BY created_at DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []protocol.Objective{}
	for rows.Next() {
		o, err := scanObjective(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *o)
	}
	return out, rows.Err()
}

// SaveObjective persists updated hub-managed fields of an objective.
func (s *Store) SaveObjective(ctx context.Context, o *protocol.Objective) error {
	now := s.now()
	o.UpdatedAt = now
	recSusp := 0
	if o.RecoverySuspended {
		recSusp = 1
	}
	active := o.ActiveTaskIDs
	if active == nil {
		active = []string{}
	}
	children := o.ChildTaskIDs
	if children == nil {
		children = []string{}
	}
	steers := o.SteerNotes
	if steers == nil {
		steers = []string{}
	}
	res, err := s.db.ExecContext(ctx, `
UPDATE objectives SET
	pinned_base_sha = ?, budget = ?, state = ?, phase = ?, revision = ?,
	wait_reason = ?, blocker = ?, next_action = ?, active_task_ids = ?, child_task_ids = ?,
	clean_audit_count = ?, clean_audit_sha = ?, last_audit_sha = ?,
	recovery_suspended = ?, steer_notes = ?, last_merge_sha = ?, last_deployment_status = ?,
	updated_at = ?
WHERE objective_id = ?`,
		o.PinnedBaseSHA, mustJSON(o.Budget), string(o.State), o.Phase, o.Revision,
		o.WaitReason, o.Blocker, o.NextAction, mustJSON(active), mustJSON(children),
		o.CleanAuditCount, o.CleanAuditSHA, o.LastAuditSHA,
		recSusp, mustJSON(steers), o.LastMergeSHA, o.LastDeploymentStatus,
		formatTime(now), o.ID,
	)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) PauseObjective(ctx context.Context, id, actor, reason string) (*protocol.Objective, error) {
	o, err := s.GetObjective(ctx, id)
	if err != nil {
		return nil, err
	}
	if o.State.IsTerminal() {
		return nil, fmt.Errorf("cannot pause terminal objective (%s)", o.State)
	}
	o.State = protocol.ObjectiveStatePaused
	o.Revision++
	if reason == "" {
		reason = "paused by operator"
	}
	o.WaitReason = reason
	if err := s.SaveObjective(ctx, o); err != nil {
		return nil, err
	}
	_ = s.AppendObjectiveEvent(ctx, o.ID, o.Revision, "OBJECTIVE_PAUSED", actor, reason)
	return o, nil
}

func (s *Store) ResumeObjective(ctx context.Context, id, actor string) (*protocol.Objective, error) {
	o, err := s.GetObjective(ctx, id)
	if err != nil {
		return nil, err
	}
	if o.State.IsTerminal() {
		return nil, fmt.Errorf("cannot resume terminal objective (%s)", o.State)
	}
	o.State = protocol.ObjectiveStatePending
	if o.PinnedBaseSHA != "" {
		o.State = protocol.ObjectiveStateWaiting
	}
	o.Revision++
	o.WaitReason = ""
	o.Blocker = ""
	if err := s.SaveObjective(ctx, o); err != nil {
		return nil, err
	}
	_ = s.AppendObjectiveEvent(ctx, o.ID, o.Revision, "OBJECTIVE_RESUMED", actor, "resumed by operator")
	return o, nil
}

func (s *Store) CancelObjective(ctx context.Context, id, actor, reason string) (*protocol.Objective, error) {
	o, err := s.GetObjective(ctx, id)
	if err != nil {
		return nil, err
	}
	o.State = protocol.ObjectiveStateCancelled
	o.Revision++
	if reason == "" {
		reason = "cancelled by operator"
	}
	o.WaitReason = ""
	o.Blocker = reason
	o.NextAction = "cancelled"
	if err := s.SaveObjective(ctx, o); err != nil {
		return nil, err
	}
	_ = s.AppendObjectiveEvent(ctx, o.ID, o.Revision, "OBJECTIVE_CANCELLED", actor, reason)
	return o, nil
}

func (s *Store) SteerObjective(ctx context.Context, id, sender, message string) (*protocol.Objective, error) {
	if strings.TrimSpace(message) == "" {
		return nil, errors.New("message is required")
	}
	o, err := s.GetObjective(ctx, id)
	if err != nil {
		return nil, err
	}
	if o.State.IsTerminal() {
		return nil, fmt.Errorf("cannot steer terminal objective (%s)", o.State)
	}
	if sender == "" {
		sender = "commander"
	}
	o.Revision++
	o.SteerNotes = append(o.SteerNotes, fmt.Sprintf("[rev %d, %s]: %s", o.Revision, sender, strings.TrimSpace(message)))
	if err := s.SaveObjective(ctx, o); err != nil {
		return nil, err
	}
	_ = s.AppendObjectiveEvent(ctx, o.ID, o.Revision, "OBJECTIVE_STEERED", sender, message)
	return o, nil
}

func (s *Store) AppendObjectiveEvent(ctx context.Context, objID string, revision int, eventType, actor, payload string) error {
	_, err := s.db.ExecContext(ctx, `
INSERT INTO objective_events (objective_id, revision, event_type, actor, payload, created_at)
VALUES (?, ?, ?, ?, ?, ?)`, objID, revision, eventType, actor, payload, formatTime(s.now()))
	return err
}

func (s *Store) ListObjectiveEvents(ctx context.Context, objID string, afterID int64) ([]protocol.ObjectiveEvent, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT id, objective_id, revision, event_type, actor, payload, created_at
FROM objective_events WHERE objective_id = ? AND id > ? ORDER BY id ASC`, objID, afterID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []protocol.ObjectiveEvent{}
	for rows.Next() {
		var e protocol.ObjectiveEvent
		var ts string
		if err := rows.Scan(&e.ID, &e.ObjectiveID, &e.Revision, &e.EventType, &e.Actor, &e.Payload, &ts); err != nil {
			return nil, err
		}
		e.CreatedAt = parseTime(ts)
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *Store) UpsertObjectiveFinding(ctx context.Context, f protocol.ObjectiveFinding) error {
	if f.ObjectiveID == "" || f.ID == "" {
		return errors.New("objective_id and finding_id are required")
	}
	now := s.now()
	tfiles := f.TargetFiles
	if tfiles == nil {
		tfiles = []string{}
	}
	reg := 0
	if f.IntroducedRegression {
		reg = 1
	}
	_, err := s.db.ExecContext(ctx, `
INSERT INTO objective_findings (
	finding_id, objective_id, title, description, severity, status, file, target_files,
	evidence, first_seen_sha, last_seen_sha, task_id, attempts, introduced_regression, created_at, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(objective_id, finding_id) DO UPDATE SET
	title = excluded.title,
	description = CASE WHEN excluded.description != '' THEN excluded.description ELSE objective_findings.description END,
	severity = CASE WHEN excluded.severity != '' THEN excluded.severity ELSE objective_findings.severity END,
	status = excluded.status,
	file = CASE WHEN excluded.file != '' THEN excluded.file ELSE objective_findings.file END,
	target_files = CASE WHEN excluded.target_files != '[]' THEN excluded.target_files ELSE objective_findings.target_files END,
	evidence = CASE WHEN excluded.evidence != '' THEN excluded.evidence ELSE objective_findings.evidence END,
	last_seen_sha = CASE WHEN excluded.last_seen_sha != '' THEN excluded.last_seen_sha ELSE objective_findings.last_seen_sha END,
	task_id = CASE WHEN excluded.task_id != '' THEN excluded.task_id ELSE objective_findings.task_id END,
	attempts = excluded.attempts,
	introduced_regression = excluded.introduced_regression,
	updated_at = excluded.updated_at`,
		f.ID, f.ObjectiveID, f.Title, f.Description, strings.ToLower(f.Severity), string(f.Status), f.File, mustJSON(tfiles),
		f.Evidence, f.FirstSeenSHA, f.LastSeenSHA, f.TaskID, f.Attempts, reg, formatTime(now), formatTime(now),
	)
	return err
}

func (s *Store) ListObjectiveFindings(ctx context.Context, objID string) ([]protocol.ObjectiveFinding, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT finding_id, objective_id, title, description, severity, status, file, target_files,
	evidence, first_seen_sha, last_seen_sha, task_id, attempts, introduced_regression, created_at, updated_at
FROM objective_findings WHERE objective_id = ? ORDER BY created_at ASC`, objID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []protocol.ObjectiveFinding{}
	for rows.Next() {
		var f protocol.ObjectiveFinding
		var status, tfilesJSON, crS, upS string
		var reg int
		if err := rows.Scan(&f.ID, &f.ObjectiveID, &f.Title, &f.Description, &f.Severity, &status, &f.File, &tfilesJSON,
			&f.Evidence, &f.FirstSeenSHA, &f.LastSeenSHA, &f.TaskID, &f.Attempts, &reg, &crS, &upS); err != nil {
			return nil, err
		}
		f.Status = protocol.FindingStatus(status)
		f.IntroducedRegression = reg != 0
		_ = json.Unmarshal([]byte(tfilesJSON), &f.TargetFiles)
		f.CreatedAt = parseTime(crS)
		f.UpdatedAt = parseTime(upS)
		out = append(out, f)
	}
	return out, rows.Err()
}

func (s *Store) RecordObjectiveAudit(ctx context.Context, a protocol.ObjectiveAudit) (*protocol.ObjectiveAudit, error) {
	now := s.now()
	comp, clean, cross := 0, 0, 0
	if a.Complete {
		comp = 1
	}
	if a.Clean {
		clean = 1
	}
	if a.CrossProvider {
		cross = 1
	}
	res, err := s.db.ExecContext(ctx, `
INSERT INTO objective_audits (
	objective_id, task_id, sha, complete, clean, coverage, summary,
	worker_id, provider, model, review_method, thread_id, child_id, attempt, cross_provider, finding_count, created_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		a.ObjectiveID, a.TaskID, a.SHA, comp, clean, a.Coverage, a.Summary,
		a.WorkerID, a.Provider, a.Model, string(a.ReviewMethod), a.ThreadID, a.ChildID, a.Attempt, cross, a.FindingCount, formatTime(now),
	)
	if err != nil {
		return nil, err
	}
	id, _ := res.LastInsertId()
	a.ID = id
	a.CreatedAt = now
	return &a, nil
}

func (s *Store) ListObjectiveAudits(ctx context.Context, objID string) ([]protocol.ObjectiveAudit, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT id, objective_id, task_id, sha, complete, clean, coverage, summary,
	worker_id, provider, model, review_method, thread_id, child_id, attempt, cross_provider, finding_count, created_at
FROM objective_audits WHERE objective_id = ? ORDER BY id ASC`, objID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []protocol.ObjectiveAudit{}
	for rows.Next() {
		var a protocol.ObjectiveAudit
		var comp, clean, cross int
		var method, crS string
		if err := rows.Scan(&a.ID, &a.ObjectiveID, &a.TaskID, &a.SHA, &comp, &clean, &a.Coverage, &a.Summary,
			&a.WorkerID, &a.Provider, &a.Model, &method, &a.ThreadID, &a.ChildID, &a.Attempt, &cross, &a.FindingCount, &crS); err != nil {
			return nil, err
		}
		a.Complete = comp != 0
		a.Clean = clean != 0
		a.CrossProvider = cross != 0
		a.ReviewMethod = protocol.ReviewMethod(method)
		a.CreatedAt = parseTime(crS)
		out = append(out, a)
	}
	return out, rows.Err()
}

func (s *Store) ListObjectiveTasks(ctx context.Context, objID string) ([]protocol.Task, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+taskSelectCols+` FROM tasks WHERE objective_id = ? ORDER BY created_at ASC`, objID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []protocol.Task{}
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *t)
	}
	return out, rows.Err()
}

// RecordObjectiveUsage adds spend and token usage to an objective's durable budget counters.
func (s *Store) RecordObjectiveUsage(ctx context.Context, objID string, costUSD float64, inTok, outTok int64) error {
	if objID == "" || (costUSD <= 0 && inTok <= 0 && outTok <= 0) {
		return nil
	}
	o, err := s.GetObjective(ctx, objID)
	if err != nil {
		return err
	}
	o.Budget.SpentUSD += costUSD
	o.Budget.InputTokens += inTok
	o.Budget.OutputTokens += outTok
	return s.SaveObjective(ctx, o)
}
