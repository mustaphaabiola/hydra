package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/mustaphaabiola/hydra/internal/protocol"
	_ "modernc.org/sqlite"
)

var (
	ErrNotFound          = errors.New("not found")
	ErrInvalidTransition = errors.New("invalid task state transition")
	ErrWorkerUnavailable = errors.New("worker unavailable or in cooldown")
	ErrCyclicDependency  = errors.New("cyclic task dependency detected")
	ErrUnknownDependency = errors.New("unknown dependency task id")
)

type Store struct {
	db    *sql.DB
	clock func() time.Time
}

// SetClock overrides the clock used by the store (for deterministic tests).
func (s *Store) SetClock(fn func() time.Time) {
	s.clock = fn
}

func (s *Store) now() time.Time {
	if s.clock != nil {
		return s.clock().UTC()
	}
	return time.Now().UTC()
}

// Open opens (or creates) a SQLite database at path (use ":memory:" for tests).
func Open(path string) (*Store, error) {
	dsn := path
	if path != ":memory:" && !strings.Contains(path, "?") {
		dsn = path + "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(ON)"
	}
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	// Single writer connection prevents SQLITE_BUSY under concurrent goroutines.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	s := &Store{db: db}
	if err := s.migrate(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("migrate sqlite: %w", err)
	}
	return s, nil
}

func (s *Store) Close() error {
	return s.db.Close()
}

func (s *Store) migrate() error {
	schema := `
CREATE TABLE IF NOT EXISTS workers (
	worker_id TEXT PRIMARY KEY,
	hostname TEXT NOT NULL,
	supported_clis TEXT NOT NULL,
	tags TEXT NOT NULL,
	status TEXT NOT NULL,
	current_task_id TEXT NOT NULL DEFAULT '',
	cooldown_until TEXT,
	last_heartbeat TEXT NOT NULL,
	registered_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS tasks (
	task_id TEXT PRIMARY KEY,
	title TEXT NOT NULL,
	prompt TEXT NOT NULL,
	required_tags TEXT NOT NULL,
	base_branch TEXT NOT NULL,
	repo TEXT NOT NULL DEFAULT '',
	repo_url TEXT NOT NULL DEFAULT '',
	pipeline TEXT NOT NULL,
	depends_on TEXT NOT NULL DEFAULT '[]',
	current_stage INTEGER NOT NULL DEFAULT 0,
	state TEXT NOT NULL,
	assigned_worker_id TEXT NOT NULL DEFAULT '',
	lease_expires_at TEXT,
	branch TEXT NOT NULL DEFAULT '',
	last_commit_sha TEXT NOT NULL DEFAULT '',
	pr_number INTEGER NOT NULL DEFAULT 0,
	pr_url TEXT NOT NULL DEFAULT '',
	ci_status TEXT NOT NULL DEFAULT '',
	summary TEXT NOT NULL DEFAULT '',
	last_error TEXT NOT NULL DEFAULT '',
	session_id TEXT NOT NULL DEFAULT '',
	needs_rebase INTEGER NOT NULL DEFAULT 0,
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS steer_messages (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	task_id TEXT NOT NULL,
	target_worker_id TEXT NOT NULL DEFAULT '',
	sender TEXT NOT NULL,
	message TEXT NOT NULL,
	delivered_at TEXT,
	acked_at TEXT,
	created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS task_events (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	task_id TEXT NOT NULL,
	event_type TEXT NOT NULL,
	actor TEXT NOT NULL,
	payload TEXT NOT NULL,
	created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS kv_config (
	key TEXT PRIMARY KEY,
	value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS file_reservations (
	path TEXT PRIMARY KEY,
	worker_id TEXT NOT NULL,
	task_id TEXT NOT NULL,
	expires_at TEXT NOT NULL,
	created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS peer_messages (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	from_agent TEXT NOT NULL,
	to_agent TEXT NOT NULL,
	topic TEXT NOT NULL DEFAULT '',
	body TEXT NOT NULL,
	created_at TEXT NOT NULL,
	consumed_at TEXT,
	consumed_by TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS shared_knowledge (
	key TEXT PRIMARY KEY,
	value TEXT NOT NULL,
	author TEXT NOT NULL DEFAULT '',
	updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS task_transcripts (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	task_id TEXT NOT NULL,
	provider TEXT NOT NULL DEFAULT '',
	role TEXT NOT NULL,
	content TEXT NOT NULL,
	created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS workflow_rules (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	name TEXT NOT NULL,
	event_type TEXT NOT NULL,
	target_worker TEXT NOT NULL DEFAULT '',
	target_tags TEXT NOT NULL DEFAULT '[]',
	action TEXT NOT NULL,
	prompt_template TEXT NOT NULL DEFAULT '',
	created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS task_checkpoints (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	task_id TEXT NOT NULL,
	worker_id TEXT NOT NULL,
	provider TEXT NOT NULL DEFAULT '',
	branch TEXT NOT NULL DEFAULT '',
	commit_sha TEXT NOT NULL,
	reason TEXT NOT NULL DEFAULT '',
	summary TEXT NOT NULL DEFAULT '',
	changed_files TEXT NOT NULL DEFAULT '[]',
	created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS worker_events (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	worker_id TEXT NOT NULL,
	kind TEXT NOT NULL,
	task_id TEXT NOT NULL DEFAULT '',
	message TEXT NOT NULL,
	created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_tasks_state ON tasks(state);
CREATE INDEX IF NOT EXISTS idx_tasks_worker ON tasks(assigned_worker_id);
CREATE INDEX IF NOT EXISTS idx_steers_task_ack ON steer_messages(task_id, acked_at);
CREATE INDEX IF NOT EXISTS idx_events_task ON task_events(task_id);
CREATE INDEX IF NOT EXISTS idx_peer_msg_to ON peer_messages(to_agent, consumed_at);
CREATE INDEX IF NOT EXISTS idx_transcript_task ON task_transcripts(task_id, id);
CREATE INDEX IF NOT EXISTS idx_checkpoints_task ON task_checkpoints(task_id, id);
CREATE INDEX IF NOT EXISTS idx_worker_events_worker ON worker_events(worker_id, id);
`
	_, err := s.db.Exec(schema)
	if err != nil {
		return err
	}
	// Idempotent migrations for pre-DAG / pre-dynamic-repo / V2 / V3 databases.
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN depends_on TEXT NOT NULL DEFAULT '[]'`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN repo_url TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN fallback_tags TEXT NOT NULL DEFAULT '[]'`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN fallback_index INTEGER NOT NULL DEFAULT 0`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN model TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN priority INTEGER NOT NULL DEFAULT 0`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN max_retries INTEGER NOT NULL DEFAULT 2`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN retry_count INTEGER NOT NULL DEFAULT 0`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN max_spend_usd REAL NOT NULL DEFAULT 0`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN spent_usd REAL NOT NULL DEFAULT 0`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN input_tokens INTEGER NOT NULL DEFAULT 0`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN output_tokens INTEGER NOT NULL DEFAULT 0`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN integration_of TEXT NOT NULL DEFAULT '[]'`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN source_issue INTEGER NOT NULL DEFAULT 0`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN implemented_by_worker_id TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN reviewed_by_worker_id TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN reviewed_commit_sha TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN review_status TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN review_rounds INTEGER NOT NULL DEFAULT 0`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN max_review_rounds INTEGER NOT NULL DEFAULT 3`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN ci_fix_attempts INTEGER NOT NULL DEFAULT 0`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN max_ci_fix_attempts INTEGER NOT NULL DEFAULT 3`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN last_checkpoint_sha TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN merge_commit_sha TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN target_files TEXT NOT NULL DEFAULT '[]'`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN changed_files TEXT NOT NULL DEFAULT '[]'`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN verify_command TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE tasks ADD COLUMN deployment_status TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE workers ADD COLUMN model TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE workers ADD COLUMN profile TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE workers ADD COLUMN subscription_tier TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE workers ADD COLUMN max_spend_usd REAL NOT NULL DEFAULT 0`)
	_, _ = s.db.Exec(`ALTER TABLE workers ADD COLUMN spent_usd REAL NOT NULL DEFAULT 0`)
	_, _ = s.db.Exec(`ALTER TABLE workers ADD COLUMN max_tokens INTEGER NOT NULL DEFAULT 0`)
	_, _ = s.db.Exec(`ALTER TABLE workers ADD COLUMN input_tokens INTEGER NOT NULL DEFAULT 0`)
	_, _ = s.db.Exec(`ALTER TABLE workers ADD COLUMN output_tokens INTEGER NOT NULL DEFAULT 0`)
	_, _ = s.db.Exec(`ALTER TABLE workers ADD COLUMN cooldown_count INTEGER NOT NULL DEFAULT 0`)
	_, _ = s.db.Exec(`ALTER TABLE workers ADD COLUMN tasks_completed INTEGER NOT NULL DEFAULT 0`)
	_, _ = s.db.Exec(`ALTER TABLE workers ADD COLUMN tasks_failed INTEGER NOT NULL DEFAULT 0`)
	_, _ = s.db.Exec(`ALTER TABLE workers ADD COLUMN version TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE peer_messages ADD COLUMN reply_to_id INTEGER NOT NULL DEFAULT 0`)
	_, _ = s.db.Exec(`ALTER TABLE peer_messages ADD COLUMN source TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE peer_messages ADD COLUMN wake_requested INTEGER NOT NULL DEFAULT 0`)
	_, _ = s.db.Exec(`ALTER TABLE peer_messages ADD COLUMN woken INTEGER NOT NULL DEFAULT 0`)
	_, _ = s.db.Exec(`ALTER TABLE shared_knowledge ADD COLUMN category TEXT NOT NULL DEFAULT 'fact'`)
	_, _ = s.db.Exec(`ALTER TABLE shared_knowledge ADD COLUMN status TEXT NOT NULL DEFAULT 'ACCEPTED'`)
	_, _ = s.db.Exec(`ALTER TABLE shared_knowledge ADD COLUMN tags TEXT NOT NULL DEFAULT '[]'`)
	_, _ = s.db.Exec(`ALTER TABLE shared_knowledge ADD COLUMN rationale TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE shared_knowledge ADD COLUMN supersedes TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE shared_knowledge ADD COLUMN task_id TEXT NOT NULL DEFAULT ''`)
	_, _ = s.db.Exec(`ALTER TABLE shared_knowledge ADD COLUMN repo TEXT NOT NULL DEFAULT ''`)
	if err := s.migrateObjectives(); err != nil {
		return err
	}
	return nil
}

var mythicTaskNames = []string{
	"pantheon", "apollo", "athena", "orion", "atlas", "hermes", "hyperion", "olympus",
	"valkyrie", "kronos", "helios", "iris", "aegis", "odyssey", "argonaut", "phoenix",
	"cerberus", "chimera", "pegasus", "icarus", "prometheus", "artemis", "poseidon", "zeus",
	"hera", "demeter", "ares", "hephaestus", "dionysus", "persephone", "hades", "nike",
	"nemesis", "chronos", "gaia", "rhea", "themis", "selene", "eos", "zephyr",
	"boreas", "triton", "siren", "titan", "oracle", "acropolis", "delphi", "sparta",
	"troy", "ithaca", "elysium", "styx", "lethe", "tartarus", "midas", "orpheus",
	"theseus", "perseus", "achilles", "hector", "ulysses", "daedalus", "minerva", "vulcan",
}

func (s *Store) newTaskID(ctx context.Context, reserved map[string]bool) string {
	var r [2]byte
	_, _ = rand.Read(r[:])
	start := (int(r[0])<<8 | int(r[1])) % len(mythicTaskNames)

	for i := 0; i < len(mythicTaskNames); i++ {
		cand := mythicTaskNames[(start+i)%len(mythicTaskNames)]
		if reserved != nil && reserved[cand] {
			continue
		}
		var exists int
		err := s.db.QueryRowContext(ctx, `SELECT 1 FROM tasks WHERE task_id = ?`, cand).Scan(&exists)
		if errors.Is(err, sql.ErrNoRows) {
			if reserved != nil {
				reserved[cand] = true
			}
			return cand
		}
	}

	var b [2]byte
	_, _ = rand.Read(b[:])
	base := mythicTaskNames[start]
	id := base + "-" + hex.EncodeToString(b[:])
	if reserved != nil {
		reserved[id] = true
	}
	return id
}

func formatTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339Nano)
}

func formatTimePtr(t *time.Time) sql.NullString {
	if t == nil {
		return sql.NullString{}
	}
	return sql.NullString{String: formatTime(*t), Valid: true}
}

func parseTime(s string) time.Time {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		t, _ = time.Parse(time.RFC3339, s)
	}
	return t.UTC()
}

func parseTimePtr(ns sql.NullString) *time.Time {
	if !ns.Valid || ns.String == "" {
		return nil
	}
	t := parseTime(ns.String)
	return &t
}

func mustJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

// --- Workers ---

func (s *Store) RegisterWorker(ctx context.Context, req protocol.RegisterWorkerRequest) (*protocol.Worker, error) {
	if req.WorkerID == "" {
		return nil, errors.New("worker_id is required")
	}
	now := s.now()
	clis := req.SupportedCLIs
	if clis == nil {
		clis = []string{}
	}
	tags := req.Tags
	if tags == nil {
		tags = []string{}
	}
	caps := req.Capabilities
	if caps == nil {
		caps = []string{}
	}
	maxSlots := req.MaxSlots
	if maxSlots <= 0 {
		maxSlots = 1
	}
	_, err := s.db.ExecContext(ctx, `
INSERT INTO workers (worker_id, hostname, supported_clis, tags, version, provider_account, max_slots, capabilities, status, current_task_id, cooldown_until, last_heartbeat, registered_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, '', NULL, ?, ?)
ON CONFLICT(worker_id) DO UPDATE SET
	hostname = excluded.hostname,
	supported_clis = excluded.supported_clis,
	tags = excluded.tags,
	version = CASE WHEN excluded.version != '' THEN excluded.version ELSE workers.version END,
	provider_account = CASE WHEN excluded.provider_account != '' THEN excluded.provider_account ELSE workers.provider_account END,
	max_slots = excluded.max_slots,
	capabilities = excluded.capabilities,
	status = CASE
		WHEN workers.status = 'PAUSED' THEN 'PAUSED'
		WHEN workers.status = 'COOLDOWN' AND workers.cooldown_until > excluded.last_heartbeat THEN 'COOLDOWN'
		ELSE 'ONLINE'
	END,
	last_heartbeat = excluded.last_heartbeat
`, req.WorkerID, req.Hostname, mustJSON(clis), mustJSON(tags), req.Version, req.ProviderAccount, maxSlots, mustJSON(caps), string(protocol.WorkerStatusOnline), formatTime(now), formatTime(now))
	if err != nil {
		return nil, err
	}
	return s.GetWorker(ctx, req.WorkerID)
}

const workerSelectCols = `worker_id, hostname, supported_clis, tags, model, profile, version, subscription_tier, provider_account, max_slots, capabilities, max_spend_usd, spent_usd, max_tokens, input_tokens, output_tokens, cooldown_count, tasks_completed, tasks_failed, status, current_task_id, cooldown_until, last_heartbeat, registered_at`

func (s *Store) GetWorker(ctx context.Context, workerID string) (*protocol.Worker, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+workerSelectCols+` FROM workers WHERE worker_id = ?`, workerID)
	return scanWorker(row)
}

func (s *Store) ListWorkers(ctx context.Context) ([]protocol.Worker, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+workerSelectCols+` FROM workers ORDER BY worker_id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []protocol.Worker{}
	for rows.Next() {
		w, err := scanWorker(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *w)
	}
	return out, rows.Err()
}

type scannable interface {
	Scan(dest ...any) error
}

func scanWorker(row scannable) (*protocol.Worker, error) {
	var (
		w             protocol.Worker
		clisJSON      string
		tagsJSON      string
		capsJSON      string
		status        string
		cooldownUntil sql.NullString
		lastHB        string
		regAt         string
	)
	if err := row.Scan(&w.ID, &w.Hostname, &clisJSON, &tagsJSON, &w.Model, &w.Profile, &w.Version, &w.SubscriptionTier, &w.ProviderAccount, &w.MaxSlots, &capsJSON, &w.MaxSpendUSD, &w.SpentUSD, &w.MaxTokens, &w.InputTokens, &w.OutputTokens, &w.CooldownCount, &w.TasksCompleted, &w.TasksFailed, &status, &w.CurrentTaskID, &cooldownUntil, &lastHB, &regAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	_ = json.Unmarshal([]byte(clisJSON), &w.SupportedCLIs)
	_ = json.Unmarshal([]byte(tagsJSON), &w.Tags)
	_ = json.Unmarshal([]byte(capsJSON), &w.Capabilities)
	if w.MaxSlots <= 0 {
		w.MaxSlots = 1
	}
	w.Status = protocol.WorkerStatus(status)
	w.CooldownUntil = parseTimePtr(cooldownUntil)
	w.LastHeartbeat = parseTime(lastHB)
	w.RegisteredAt = parseTime(regAt)
	return &w, nil
}

// Heartbeat updates worker liveness and renews the lease on its active task (FR-06).
func (s *Store) Heartbeat(ctx context.Context, workerID, taskID string, leaseDuration time.Duration) (*time.Time, bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now().UTC()
	var currentStatus string
	var cooldownUntil sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT status, cooldown_until FROM workers WHERE worker_id = ?`, workerID).Scan(&currentStatus, &cooldownUntil)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, false, ErrNotFound
		}
		return nil, false, err
	}

	newStatus := currentStatus
	if currentStatus == string(protocol.WorkerStatusOffline) {
		newStatus = string(protocol.WorkerStatusOnline)
	}
	if currentStatus == string(protocol.WorkerStatusCooldown) {
		if cu := parseTimePtr(cooldownUntil); cu != nil && !cu.After(now) {
			newStatus = string(protocol.WorkerStatusOnline)
			cooldownUntil = sql.NullString{}
		}
	}

	_, err = tx.ExecContext(ctx, `UPDATE workers SET last_heartbeat = ?, status = ?, cooldown_until = ? WHERE worker_id = ?`,
		formatTime(now), newStatus, cooldownUntil, workerID)
	if err != nil {
		return nil, false, err
	}

	var leaseExp *time.Time
	cancelTask := false
	if taskID != "" {
		var assignedWorker, state string
		err = tx.QueryRowContext(ctx, `SELECT assigned_worker_id, state FROM tasks WHERE task_id = ?`, taskID).Scan(&assignedWorker, &state)
		if err == nil {
			if state == string(protocol.TaskStateCancelled) || assignedWorker != workerID {
				cancelTask = true
			} else {
				exp := now.Add(leaseDuration)
				leaseExp = &exp
				_, err = tx.ExecContext(ctx, `UPDATE tasks SET lease_expires_at = ?, updated_at = ? WHERE task_id = ? AND assigned_worker_id = ?`,
					formatTime(exp), formatTime(now), taskID, workerID)
				if err != nil {
					return nil, false, err
				}
			}
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, false, err
	}
	return leaseExp, cancelTask, nil
}

// SetWorkerCooldown puts a worker into COOLDOWN and re-queues its active task (FR-07).
func (s *Store) SetWorkerCooldown(ctx context.Context, workerID string, until time.Time, reason string) (*protocol.Task, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now().UTC()
	if until.IsZero() {
		until = now.Add(5 * time.Minute)
	}

	var currentTaskID string
	err = tx.QueryRowContext(ctx, `SELECT current_task_id FROM workers WHERE worker_id = ?`, workerID).Scan(&currentTaskID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}

	_, err = tx.ExecContext(ctx, `
UPDATE workers SET status = ?, cooldown_until = ?, current_task_id = '', cooldown_count = cooldown_count + 1, last_heartbeat = ?
WHERE worker_id = ?`, string(protocol.WorkerStatusCooldown), formatTime(until), formatTime(now), workerID)
	if err != nil {
		return nil, err
	}

	var requeuedID string
	if currentTaskID != "" {
		res, err := tx.ExecContext(ctx, `
UPDATE tasks
SET state = ?, assigned_worker_id = '', lease_expires_at = NULL, session_id = '', last_error = ?, updated_at = ?
WHERE task_id = ? AND assigned_worker_id = ? AND state NOT IN ('MERGED', 'FAILED', 'CANCELLED')`,
			string(protocol.TaskStateQueued), "worker "+workerID+" entered cooldown: "+reason, formatTime(now), currentTaskID, workerID)
		if err != nil {
			return nil, err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			requeuedID = currentTaskID
			_, _ = tx.ExecContext(ctx, `
INSERT INTO task_events (task_id, event_type, actor, payload, created_at)
VALUES (?, 'COOLDOWN_REQUEUE', ?, ?, ?)`,
				currentTaskID, workerID, mustJSON(map[string]any{"reason": reason, "cooldown_until": until}), formatTime(now))
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}
	if requeuedID == "" {
		return nil, nil
	}
	return s.GetTask(ctx, requeuedID)
}

// RecoverCooledDownWorkers moves workers whose cooldown has elapsed back to ONLINE.
func (s *Store) RecoverCooledDownWorkers(ctx context.Context, now time.Time) (int64, error) {
	res, err := s.db.ExecContext(ctx, `
UPDATE workers SET status = 'ONLINE', cooldown_until = NULL
WHERE status = 'COOLDOWN' AND cooldown_until IS NOT NULL AND cooldown_until <= ?`, formatTime(now))
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// SetWorkerPaused pauses or resumes a worker so it stops or resumes claiming tasks without restarting.
func (s *Store) SetWorkerPaused(ctx context.Context, workerID string, paused bool) (*protocol.Worker, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	var status, currentTaskID string
	err = tx.QueryRowContext(ctx, `SELECT status, current_task_id FROM workers WHERE worker_id = ?`, workerID).Scan(&status, &currentTaskID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}

	newStatus := status
	if paused {
		newStatus = string(protocol.WorkerStatusPaused)
	} else if status == string(protocol.WorkerStatusPaused) {
		if currentTaskID != "" {
			newStatus = string(protocol.WorkerStatusBusy)
		} else {
			newStatus = string(protocol.WorkerStatusOnline)
		}
	}

	if _, err := tx.ExecContext(ctx, `UPDATE workers SET status = ? WHERE worker_id = ?`, newStatus, workerID); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return s.GetWorker(ctx, workerID)
}

// --- Tasks ---

func (s *Store) CreateTask(ctx context.Context, req protocol.DispatchTaskRequest) (*protocol.Task, error) {
	if strings.TrimSpace(req.Title) == "" {
		return nil, errors.New("title is required")
	}
	if strings.TrimSpace(req.Prompt) == "" {
		return nil, errors.New("prompt is required")
	}
	baseBranch := req.BaseBranch
	if baseBranch == "" {
		baseBranch = "main"
	}
	tags := req.RequiredTags
	if tags == nil {
		tags = []string{}
	}
	pipeline := req.Pipeline
	if len(pipeline) == 0 {
		pipeline = []protocol.PipelineStage{
			{Kind: protocol.StageImplement, RequiredTags: tags},
		}
	}
	deps := req.DependsOn
	if deps == nil {
		deps = []string{}
	}
	for _, depID := range deps {
		if _, err := s.GetTask(ctx, depID); err != nil {
			return nil, fmt.Errorf("%w: %s", ErrUnknownDependency, depID)
		}
	}
	fallbackTags := req.FallbackTags
	if fallbackTags == nil {
		fallbackTags = [][]string{}
	}
	integrationOf := req.IntegrationOf
	if integrationOf == nil {
		integrationOf = []string{}
	}
	targetFiles := req.TargetFiles
	if targetFiles == nil {
		targetFiles = []string{}
	}
	maxRetries := req.MaxRetries
	if maxRetries <= 0 {
		maxRetries = 2
	}
	maxReviewRounds := req.MaxReviewRounds
	if maxReviewRounds <= 0 {
		maxReviewRounds = 3
	}
	maxCIFixAttempts := req.MaxCIFixAttempts
	if maxCIFixAttempts <= 0 {
		maxCIFixAttempts = 3
	}
	now := s.now()
	id := s.newTaskID(ctx, nil)
	readOnly := 0
	if req.ReadOnly {
		readOnly = 1
	}
	accCriteria := req.AcceptanceCriteria
	if accCriteria == nil {
		accCriteria = []string{}
	}

	_, err := s.db.ExecContext(ctx, `
INSERT INTO tasks (task_id, title, prompt, required_tags, fallback_tags, fallback_index, model, priority, max_retries, retry_count, max_spend_usd, spent_usd, base_branch, repo, repo_url, pipeline, depends_on, integration_of, target_files, verify_command, source_issue, max_review_rounds, max_ci_fix_attempts, objective_id, objective_revision, review_policy, pinned_sha, read_only, acceptance_criteria, current_stage, state, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, 0, ?, ?, ?, 0, ?, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?)`,
		id, req.Title, req.Prompt, mustJSON(tags), mustJSON(fallbackTags), req.Model, req.Priority, maxRetries, req.MaxSpendUSD, baseBranch, req.Repo, req.RepoURL, mustJSON(pipeline), mustJSON(deps), mustJSON(integrationOf), mustJSON(targetFiles), strings.TrimSpace(req.VerifyCommand), req.SourceIssue, maxReviewRounds, maxCIFixAttempts,
		req.ObjectiveID, req.ObjectiveRevision, req.ReviewPolicy, req.PinnedSHA, readOnly, mustJSON(accCriteria),
		string(protocol.TaskStateQueued), formatTime(now), formatTime(now))
	if err != nil {
		return nil, err
	}
	_ = s.AppendEvent(ctx, id, "TASK_DISPATCHED", "commander", mustJSON(req))
	return s.GetTask(ctx, id)
}

// CreateDAG atomically validates (existence + Kahn's cycle check) and inserts a multi-task DAG.
func (s *Store) CreateDAG(ctx context.Context, req protocol.DispatchDAGRequest) (*protocol.DispatchDAGResponse, error) {
	if len(req.Tasks) == 0 {
		return nil, errors.New("dag must contain at least one task")
	}

	refToID := make(map[string]string, len(req.Tasks))
	reserved := make(map[string]bool, len(req.Tasks))
	for i, sp := range req.Tasks {
		ref := strings.TrimSpace(sp.Ref)
		if ref == "" {
			ref = fmt.Sprintf("node-%d", i+1)
			req.Tasks[i].Ref = ref
		}
		if _, dup := refToID[ref]; dup {
			return nil, fmt.Errorf("duplicate dag ref %q", ref)
		}
		if strings.TrimSpace(sp.Title) == "" || strings.TrimSpace(sp.Prompt) == "" {
			return nil, fmt.Errorf("dag task %q requires title and prompt", ref)
		}
		refToID[ref] = s.newTaskID(ctx, reserved)
	}

	// Validate dependencies & run Kahn's topological sort to reject cycles.
	inDegree := make(map[string]int, len(req.Tasks))
	adj := make(map[string][]string, len(req.Tasks))
	for _, sp := range req.Tasks {
		inDegree[sp.Ref] = 0
	}
	for _, sp := range req.Tasks {
		for _, dep := range sp.DependsOn {
			if dep == sp.Ref {
				return nil, fmt.Errorf("%w: %s depends on itself", ErrCyclicDependency, sp.Ref)
			}
			if _, isLocal := refToID[dep]; isLocal {
				adj[dep] = append(adj[dep], sp.Ref)
				inDegree[sp.Ref]++
			} else {
				if _, err := s.GetTask(ctx, dep); err != nil {
					return nil, fmt.Errorf("%w: %s", ErrUnknownDependency, dep)
				}
			}
		}
	}

	queue := make([]string, 0, len(req.Tasks))
	for ref, deg := range inDegree {
		if deg == 0 {
			queue = append(queue, ref)
		}
	}
	visited := 0
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		visited++
		for _, nxt := range adj[cur] {
			inDegree[nxt]--
			if inDegree[nxt] == 0 {
				queue = append(queue, nxt)
			}
		}
	}
	if visited != len(req.Tasks) {
		return nil, ErrCyclicDependency
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now().UTC()
	createdIDs := make([]string, 0, len(req.Tasks))
	for _, sp := range req.Tasks {
		id := refToID[sp.Ref]
		baseBranch := sp.BaseBranch
		if baseBranch == "" {
			baseBranch = req.BaseBranch
		}
		if baseBranch == "" {
			baseBranch = "main"
		}
		repo := sp.Repo
		if repo == "" {
			repo = req.Repo
		}
		repoURL := sp.RepoURL
		if repoURL == "" {
			repoURL = req.RepoURL
		}
		tags := sp.RequiredTags
		if tags == nil {
			tags = []string{}
		}
		pipeline := sp.Pipeline
		if len(pipeline) == 0 {
			pipeline = []protocol.PipelineStage{{Kind: protocol.StageImplement, RequiredTags: tags}}
		}
		resolvedDeps := make([]string, 0, len(sp.DependsOn))
		for _, dep := range sp.DependsOn {
			if mapped, ok := refToID[dep]; ok {
				resolvedDeps = append(resolvedDeps, mapped)
			} else {
				resolvedDeps = append(resolvedDeps, dep)
			}
		}

		targetFiles := sp.TargetFiles
		if targetFiles == nil {
			targetFiles = []string{}
		}
		_, err := tx.ExecContext(ctx, `
INSERT INTO tasks (task_id, title, prompt, required_tags, base_branch, repo, repo_url, pipeline, depends_on, target_files, verify_command, current_stage, state, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?)`,
			id, sp.Title, sp.Prompt, mustJSON(tags), baseBranch, repo, repoURL, mustJSON(pipeline), mustJSON(resolvedDeps), mustJSON(targetFiles), strings.TrimSpace(sp.VerifyCommand),
			string(protocol.TaskStateQueued), formatTime(now), formatTime(now))
		if err != nil {
			return nil, err
		}
		_, _ = tx.ExecContext(ctx, `
INSERT INTO task_events (task_id, event_type, actor, payload, created_at)
VALUES (?, 'TASK_DISPATCHED', 'commander', ?, ?)`, id, mustJSON(sp), formatTime(now))
		createdIDs = append(createdIDs, id)
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}

	tasks := make([]protocol.Task, 0, len(createdIDs))
	for _, id := range createdIDs {
		if t, err := s.GetTask(ctx, id); err == nil {
			tasks = append(tasks, *t)
		}
	}
	return &protocol.DispatchDAGResponse{Tasks: tasks, RefMap: refToID}, nil
}

const taskSelectCols = `task_id, title, prompt, required_tags, fallback_tags, fallback_index, model, priority, max_retries, retry_count, max_spend_usd, spent_usd, input_tokens, output_tokens, base_branch, repo, repo_url, pipeline, depends_on, integration_of, source_issue, current_stage, state,
       assigned_worker_id, implemented_by_worker_id, reviewed_by_worker_id, reviewed_commit_sha, review_status, review_rounds, max_review_rounds, ci_fix_attempts, max_ci_fix_attempts, lease_expires_at, branch, last_commit_sha, last_checkpoint_sha, merge_commit_sha, target_files, changed_files, verify_command, pr_number, pr_url,
       ci_status, deployment_status, summary, last_error, session_id, needs_rebase,
       objective_id, objective_revision, attempt, review_policy, review_method, review_provider, review_model, review_thread_id, review_child_id, review_cross_provider, pinned_sha, read_only, allowed_reviewer_id, structured_output, test_evidence, acceptance_criteria,
       created_at, updated_at`

func (s *Store) GetTask(ctx context.Context, taskID string) (*protocol.Task, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+taskSelectCols+` FROM tasks WHERE task_id = ?`, taskID)
	return scanTask(row)
}

func (s *Store) ListTasks(ctx context.Context) ([]protocol.Task, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+taskSelectCols+` FROM tasks ORDER BY created_at DESC`)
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

func scanTask(row scannable) (*protocol.Task, error) {
	var (
		t                 protocol.Task
		tagsJSON          string
		fallbackTagsJSON  string
		pipelineJSON      string
		depsJSON          string
		integrationOfJSON string
		targetFilesJSON   string
		changedFilesJSON  string
		accCriteriaJSON   string
		state             string
		leaseExp          sql.NullString
		needsRebase       int
		revCrossProv      int
		readOnly          int
		createdAt         string
		updatedAt         string
	)
	if err := row.Scan(
		&t.ID, &t.Title, &t.Prompt, &tagsJSON, &fallbackTagsJSON, &t.FallbackIndex, &t.Model,
		&t.Priority, &t.MaxRetries, &t.RetryCount, &t.MaxSpendUSD, &t.SpentUSD, &t.InputTokens, &t.OutputTokens,
		&t.BaseBranch, &t.Repo, &t.RepoURL, &pipelineJSON, &depsJSON, &integrationOfJSON, &t.SourceIssue,
		&t.CurrentStage, &state, &t.AssignedWorkerID, &t.ImplementedByWorkerID, &t.ReviewedByWorkerID,
		&t.ReviewedCommitSHA, &t.ReviewStatus, &t.ReviewRounds, &t.MaxReviewRounds, &t.CIFixAttempts, &t.MaxCIFixAttempts,
		&leaseExp, &t.Branch, &t.LastCommitSHA, &t.LastCheckpointSHA, &t.MergeCommitSHA, &targetFilesJSON, &changedFilesJSON, &t.VerifyCommand,
		&t.PRNumber, &t.PRURL, &t.CIStatus, &t.DeploymentStatus, &t.Summary, &t.LastError, &t.SessionID, &needsRebase,
		&t.ObjectiveID, &t.ObjectiveRevision, &t.Attempt, &t.ReviewPolicy, &t.ReviewMethod, &t.ReviewProvider, &t.ReviewModel, &t.ReviewThreadID, &t.ReviewChildID, &revCrossProv, &t.PinnedSHA, &readOnly, &t.AllowedReviewerID, &t.StructuredOutput, &t.TestEvidence, &accCriteriaJSON,
		&createdAt, &updatedAt,
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	_ = json.Unmarshal([]byte(tagsJSON), &t.RequiredTags)
	_ = json.Unmarshal([]byte(fallbackTagsJSON), &t.FallbackTags)
	_ = json.Unmarshal([]byte(pipelineJSON), &t.Pipeline)
	_ = json.Unmarshal([]byte(depsJSON), &t.DependsOn)
	_ = json.Unmarshal([]byte(integrationOfJSON), &t.IntegrationOf)
	_ = json.Unmarshal([]byte(targetFilesJSON), &t.TargetFiles)
	_ = json.Unmarshal([]byte(changedFilesJSON), &t.ChangedFiles)
	_ = json.Unmarshal([]byte(accCriteriaJSON), &t.AcceptanceCriteria)
	t.State = protocol.TaskState(state)
	t.LeaseExpiresAt = parseTimePtr(leaseExp)
	t.NeedsRebase = needsRebase != 0
	t.ReviewCrossProvider = revCrossProv != 0
	t.ReadOnly = readOnly != 0
	t.CreatedAt = parseTime(createdAt)
	t.UpdatedAt = parseTime(updatedAt)
	return &t, nil
}

func shortHost(host string) string {
	h := strings.TrimSpace(host)
	if i := strings.IndexByte(h, '.'); i > 0 {
		h = h[:i]
	}
	return strings.ToLower(h)
}

func hasAllTags(workerTags, required []string) bool {
	if len(required) == 0 {
		return true
	}
	set := make(map[string]struct{}, len(workerTags))
	for _, t := range workerTags {
		set[strings.ToLower(strings.TrimSpace(t))] = struct{}{}
	}
	for _, r := range required {
		if _, ok := set[strings.ToLower(strings.TrimSpace(r))]; !ok {
			return false
		}
	}
	return true
}

// ClaimNextTask atomically leases the oldest eligible task matching the worker's tags (FR-06).
func (s *Store) ClaimNextTask(ctx context.Context, workerID string, leaseDuration time.Duration) (*protocol.Task, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	wRow := tx.QueryRowContext(ctx, `SELECT `+workerSelectCols+` FROM workers WHERE worker_id = ?`, workerID)
	w, err := scanWorker(wRow)
	if err != nil {
		return nil, err
	}
	now := s.now()
	if w.Status == protocol.WorkerStatusPaused {
		return nil, nil
	}
	if w.MaxSpendUSD > 0 && w.SpentUSD >= w.MaxSpendUSD {
		return nil, nil
	}
	if w.MaxTokens > 0 && (w.InputTokens+w.OutputTokens) >= w.MaxTokens {
		return nil, nil
	}
	if w.Status == protocol.WorkerStatusCooldown && w.CooldownUntil != nil && w.CooldownUntil.After(now) {
		return nil, ErrWorkerUnavailable
	}
	if w.CurrentTaskID != "" {
		// Worker already holds a task; don't double-assign.
		return nil, nil
	}

	// Find candidate tasks in QUEUED, REVIEW (unassigned), or ADDRESSING_FEEDBACK (unassigned), ordered by priority DESC, created_at ASC.
	rows, err := tx.QueryContext(ctx, `SELECT `+taskSelectCols+` FROM tasks
WHERE assigned_worker_id = '' AND state IN ('QUEUED', 'REVIEW', 'ADDRESSING_FEEDBACK')
ORDER BY priority DESC, created_at ASC`)
	if err != nil {
		return nil, err
	}

	var candidates []*protocol.Task
	workerCaps := append(append([]string{}, w.Tags...), w.SupportedCLIs...)
	if w.ID != "" {
		workerCaps = append(workerCaps, w.ID)
	}
	if sh := shortHost(w.Hostname); sh != "" {
		workerCaps = append(workerCaps, sh)
	}
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			_ = rows.Close()
			return nil, err
		}
		// Strict review guarantee: prevent self-review by the worker that implemented the task,
		// EXCEPT via the narrow, hub-authorised solo fallback path (native_subagent or fresh_thread).
		if t.State == protocol.TaskStateReview {
			if t.ReviewPolicy == string(protocol.ReviewPolicyHumanApproval) {
				continue
			}
			if t.ReviewMethod == string(protocol.ReviewMethodWaitingForReviewer) {
				continue
			}
			if t.AllowedReviewerID != "" && t.AllowedReviewerID != workerID {
				continue
			}
			if t.ImplementedByWorkerID != "" && t.ImplementedByWorkerID == workerID {
				soloAllowed := t.AllowedReviewerID == workerID &&
					(t.ReviewMethod == string(protocol.ReviewMethodNativeSubagent) || t.ReviewMethod == string(protocol.ReviewMethodFreshThread))
				if !soloAllowed {
					continue
				}
			}
			if t.ReviewPolicy == string(protocol.ReviewPolicyDistinctProvider) && t.ImplementedByWorkerID != "" {
				var implCLIsJSON string
				if err := tx.QueryRowContext(ctx, `SELECT supported_clis FROM workers WHERE worker_id = ?`, t.ImplementedByWorkerID).Scan(&implCLIsJSON); err == nil {
					var implCLIs []string
					_ = json.Unmarshal([]byte(implCLIsJSON), &implCLIs)
					if len(implCLIs) > 0 && len(w.SupportedCLIs) > 0 && strings.EqualFold(implCLIs[0], w.SupportedCLIs[0]) {
						continue
					}
				}
			}
		}
		if t.ObjectiveID != "" {
			var objState string
			if err := tx.QueryRowContext(ctx, `SELECT state FROM objectives WHERE objective_id = ?`, t.ObjectiveID).Scan(&objState); err == nil {
				st := protocol.ObjectiveState(objState)
				if st == protocol.ObjectiveStatePaused || st == protocol.ObjectiveStateCancelled || st == protocol.ObjectiveStateBlocked || st == protocol.ObjectiveStateCompleted {
					continue
				}
			}
		}
		if hasAllTags(workerCaps, t.ActiveRequiredTags()) {
			candidates = append(candidates, t)
		}
	}
	_ = rows.Close()

	// Purge expired file reservations and load active ones to enforce pre-execution file locking.
	_, _ = tx.ExecContext(ctx, `DELETE FROM file_reservations WHERE expires_at <= ?`, formatTime(now))
	var activeRes []protocol.FileReservation
	if resRows, rerr := tx.QueryContext(ctx, `SELECT path, worker_id, task_id FROM file_reservations`); rerr == nil {
		for resRows.Next() {
			var r protocol.FileReservation
			if resRows.Scan(&r.Path, &r.WorkerID, &r.TaskID) == nil {
				activeRes = append(activeRes, r)
			}
		}
		_ = resRows.Close()
	}

	// Pick the first candidate whose DAG dependencies are all MERGED, budget is within limits,
	// and declared target_files do not conflict with any active file reservation.
	var candidate *protocol.Task
	for _, t := range candidates {
		if t.MaxSpendUSD > 0 && t.SpentUSD >= t.MaxSpendUSD {
			continue
		}
		if !depsSatisfiedTx(ctx, tx, t.DependsOn) {
			continue
		}
		if len(t.TargetFiles) > 0 && hasReservationConflict(t.ID, t.TargetFiles, activeRes) {
			continue
		}
		candidate = t
		break
	}
	if candidate == nil {
		return nil, nil
	}

	// Atomically reserve declared target_files for this task before execution starts (Orbit-style).
	// Read-only tasks (audit/review/plan) never modify files and must not hold write reservations.
	if !candidate.ReadOnly && len(candidate.TargetFiles) > 0 {
		resExp := now.Add(30 * time.Minute)
		for _, raw := range candidate.TargetFiles {
			p := normalizeResPath(raw)
			if p == "" {
				continue
			}
			_, _ = tx.ExecContext(ctx, `
INSERT INTO file_reservations (path, worker_id, task_id, expires_at, created_at)
VALUES (?, ?, ?, ?, ?)
ON CONFLICT(path) DO UPDATE SET worker_id = excluded.worker_id, task_id = excluded.task_id, expires_at = excluded.expires_at`,
				p, workerID, candidate.ID, formatTime(resExp), formatTime(now))
		}
	}

	exp := now.Add(leaseDuration)
	nextAttempt := candidate.Attempt + 1
	_, err = tx.ExecContext(ctx, `
UPDATE tasks
SET state = ?, assigned_worker_id = ?, lease_expires_at = ?, attempt = ?, updated_at = ?
WHERE task_id = ? AND assigned_worker_id = ''`,
		string(protocol.TaskStateLeased), workerID, formatTime(exp), nextAttempt, formatTime(now), candidate.ID)
	if err != nil {
		return nil, err
	}

	_, err = tx.ExecContext(ctx, `
UPDATE workers SET status = ?, current_task_id = ?, last_heartbeat = ?
WHERE worker_id = ?`, string(protocol.WorkerStatusBusy), candidate.ID, formatTime(now), workerID)
	if err != nil {
		return nil, err
	}

	_, _ = tx.ExecContext(ctx, `
INSERT INTO task_events (task_id, event_type, actor, payload, created_at)
VALUES (?, 'TASK_LEASED', ?, ?, ?)`,
		candidate.ID, workerID, mustJSON(map[string]any{"stage": candidate.CurrentStage, "attempt": nextAttempt, "lease_expires_at": exp}), formatTime(now))

	if err := tx.Commit(); err != nil {
		return nil, err
	}

	candidate.State = protocol.TaskStateLeased
	candidate.AssignedWorkerID = workerID
	candidate.LeaseExpiresAt = &exp
	candidate.Attempt = nextAttempt
	candidate.UpdatedAt = now
	return candidate, nil
}

// TransitionTask updates a task's state with deterministic state-machine validation (FR-05).
func (s *Store) TransitionTask(ctx context.Context, taskID string, to protocol.TaskState, actor, reason string) (*protocol.Task, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	t, err := scanTask(tx.QueryRowContext(ctx, `SELECT `+taskSelectCols+` FROM tasks WHERE task_id = ?`, taskID))
	if err != nil {
		return nil, err
	}

	if !protocol.ValidTransition(t.State, to) {
		return nil, fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, t.State, to)
	}

	now := time.Now().UTC()
	releaseWorker := to == protocol.TaskStateQueued || to == protocol.TaskStateCIPending ||
		to == protocol.TaskStateReview || to == protocol.TaskStateApproved ||
		to == protocol.TaskStateMerged || to == protocol.TaskStateFailed || to == protocol.TaskStateCancelled

	assigned := t.AssignedWorkerID
	leaseExp := formatTimePtr(t.LeaseExpiresAt)
	if releaseWorker {
		if assigned != "" {
			_, _ = tx.ExecContext(ctx, `
UPDATE workers SET current_task_id = '', status = CASE WHEN status = 'BUSY' THEN 'ONLINE' ELSE status END
WHERE worker_id = ? AND current_task_id = ?`, assigned, taskID)
		}
		assigned = ""
		leaseExp = sql.NullString{}
	} else if to == protocol.TaskStateNeedsInput {
		// Tasks waiting on human intervention (including checkpoint push failures) must never expire back to QUEUED.
		leaseExp = sql.NullString{}
	}

	lastErr := t.LastError
	if to == protocol.TaskStateFailed || to == protocol.TaskStateCancelled || (to == protocol.TaskStateNeedsInput && reason != "") {
		lastErr = reason
	}

	_, err = tx.ExecContext(ctx, `
UPDATE tasks SET state = ?, assigned_worker_id = ?, lease_expires_at = ?, last_error = ?, updated_at = ?
WHERE task_id = ?`, string(to), assigned, leaseExp, lastErr, formatTime(now), taskID)
	if err != nil {
		return nil, err
	}

	_, _ = tx.ExecContext(ctx, `
INSERT INTO task_events (task_id, event_type, actor, payload, created_at)
VALUES (?, 'STATE_TRANSITION', ?, ?, ?)`,
		taskID, actor, mustJSON(map[string]any{"from": t.State, "to": to, "reason": reason}), formatTime(now))

	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return s.GetTask(ctx, taskID)
}

// UpdateTaskFields updates mutable task metadata (branch, commit, PR, CI, summary, stage, etc.).
type TaskUpdate struct {
	CurrentStage          *int
	Branch                *string
	LastCommitSHA         *string
	LastCheckpointSHA     *string
	ChangedFiles          *[]string
	PRNumber              *int
	PRURL                 *string
	CIStatus              *string
	Summary               *string
	LastError             *string
	SessionID             *string
	NeedsRebase           *bool
	ImplementedByWorkerID *string
	ReviewedByWorkerID    *string
	ReviewedCommitSHA     *string
	ReviewStatus          *string
	ReviewRounds          *int
	CIFixAttempts         *int
	ReviewPolicy          *string
	ReviewMethod          *string
	ReviewProvider        *string
	ReviewModel           *string
	ReviewThreadID        *string
	ReviewChildID         *string
	ReviewCrossProvider   *bool
	PinnedSHA             *string
	ReadOnly              *bool
	AllowedReviewerID     *string
	StructuredOutput      *string
	TestEvidence          *string
}

func (s *Store) UpdateTaskFields(ctx context.Context, taskID string, upd TaskUpdate) (*protocol.Task, error) {
	sets := []string{"updated_at = ?"}
	args := []any{formatTime(time.Now().UTC())}

	if upd.CurrentStage != nil {
		sets = append(sets, "current_stage = ?")
		args = append(args, *upd.CurrentStage)
	}
	if upd.Branch != nil {
		sets = append(sets, "branch = ?")
		args = append(args, *upd.Branch)
	}
	if upd.LastCommitSHA != nil {
		sets = append(sets, "last_commit_sha = ?")
		args = append(args, *upd.LastCommitSHA)
	}
	if upd.LastCheckpointSHA != nil {
		sets = append(sets, "last_checkpoint_sha = ?")
		args = append(args, *upd.LastCheckpointSHA)
	}
	if upd.ChangedFiles != nil {
		sets = append(sets, "changed_files = ?")
		args = append(args, mustJSON(*upd.ChangedFiles))
	}
	if upd.PRNumber != nil {
		sets = append(sets, "pr_number = ?")
		args = append(args, *upd.PRNumber)
	}
	if upd.PRURL != nil {
		sets = append(sets, "pr_url = ?")
		args = append(args, *upd.PRURL)
	}
	if upd.CIStatus != nil {
		sets = append(sets, "ci_status = ?")
		args = append(args, *upd.CIStatus)
	}
	if upd.Summary != nil {
		sets = append(sets, "summary = ?")
		args = append(args, *upd.Summary)
	}
	if upd.LastError != nil {
		sets = append(sets, "last_error = ?")
		args = append(args, *upd.LastError)
	}
	if upd.SessionID != nil {
		sets = append(sets, "session_id = ?")
		args = append(args, *upd.SessionID)
	}
	if upd.NeedsRebase != nil {
		v := 0
		if *upd.NeedsRebase {
			v = 1
		}
		sets = append(sets, "needs_rebase = ?")
		args = append(args, v)
	}
	if upd.ImplementedByWorkerID != nil {
		sets = append(sets, "implemented_by_worker_id = ?")
		args = append(args, *upd.ImplementedByWorkerID)
	}
	if upd.ReviewedByWorkerID != nil {
		sets = append(sets, "reviewed_by_worker_id = ?")
		args = append(args, *upd.ReviewedByWorkerID)
	}
	if upd.ReviewedCommitSHA != nil {
		sets = append(sets, "reviewed_commit_sha = ?")
		args = append(args, *upd.ReviewedCommitSHA)
	}
	if upd.ReviewStatus != nil {
		sets = append(sets, "review_status = ?")
		args = append(args, *upd.ReviewStatus)
	}
	if upd.ReviewRounds != nil {
		sets = append(sets, "review_rounds = ?")
		args = append(args, *upd.ReviewRounds)
	}
	if upd.CIFixAttempts != nil {
		sets = append(sets, "ci_fix_attempts = ?")
		args = append(args, *upd.CIFixAttempts)
	}
	if upd.ReviewPolicy != nil {
		sets = append(sets, "review_policy = ?")
		args = append(args, *upd.ReviewPolicy)
	}
	if upd.ReviewMethod != nil {
		sets = append(sets, "review_method = ?")
		args = append(args, *upd.ReviewMethod)
	}
	if upd.ReviewProvider != nil {
		sets = append(sets, "review_provider = ?")
		args = append(args, *upd.ReviewProvider)
	}
	if upd.ReviewModel != nil {
		sets = append(sets, "review_model = ?")
		args = append(args, *upd.ReviewModel)
	}
	if upd.ReviewThreadID != nil {
		sets = append(sets, "review_thread_id = ?")
		args = append(args, *upd.ReviewThreadID)
	}
	if upd.ReviewChildID != nil {
		sets = append(sets, "review_child_id = ?")
		args = append(args, *upd.ReviewChildID)
	}
	if upd.ReviewCrossProvider != nil {
		v := 0
		if *upd.ReviewCrossProvider {
			v = 1
		}
		sets = append(sets, "review_cross_provider = ?")
		args = append(args, v)
	}
	if upd.PinnedSHA != nil {
		sets = append(sets, "pinned_sha = ?")
		args = append(args, *upd.PinnedSHA)
	}
	if upd.ReadOnly != nil {
		v := 0
		if *upd.ReadOnly {
			v = 1
		}
		sets = append(sets, "read_only = ?")
		args = append(args, v)
	}
	if upd.AllowedReviewerID != nil {
		sets = append(sets, "allowed_reviewer_id = ?")
		args = append(args, *upd.AllowedReviewerID)
	}
	if upd.StructuredOutput != nil {
		sets = append(sets, "structured_output = ?")
		args = append(args, *upd.StructuredOutput)
	}
	if upd.TestEvidence != nil {
		sets = append(sets, "test_evidence = ?")
		args = append(args, *upd.TestEvidence)
	}

	args = append(args, taskID)
	q := "UPDATE tasks SET " + strings.Join(sets, ", ") + " WHERE task_id = ?"
	res, err := s.db.ExecContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return nil, ErrNotFound
	}
	return s.GetTask(ctx, taskID)
}

// ExpireLeases marks workers with expired leases OFFLINE and returns their tasks to QUEUED (FR-06).
func (s *Store) ExpireLeases(ctx context.Context, now time.Time) ([]protocol.Task, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.QueryContext(ctx, `
SELECT task_id, assigned_worker_id FROM tasks
WHERE assigned_worker_id != '' AND lease_expires_at IS NOT NULL AND lease_expires_at <= ?
AND state IN ('LEASED', 'RUNNING')`, formatTime(now))
	if err != nil {
		return nil, err
	}
	type expired struct {
		taskID   string
		workerID string
	}
	var list []expired
	for rows.Next() {
		var e expired
		if err := rows.Scan(&e.taskID, &e.workerID); err != nil {
			_ = rows.Close()
			return nil, err
		}
		list = append(list, e)
	}
	_ = rows.Close()

	for _, e := range list {
		_, err = tx.ExecContext(ctx, `
UPDATE workers SET status = 'OFFLINE', current_task_id = ''
WHERE worker_id = ?`, e.workerID)
		if err != nil {
			return nil, err
		}
		// Release file reservations held by the expired task so other workers aren't blocked.
		_, _ = tx.ExecContext(ctx, `DELETE FROM file_reservations WHERE task_id = ?`, e.taskID)

		var retryCount, maxRetries int
		_ = tx.QueryRowContext(ctx, `SELECT retry_count, max_retries FROM tasks WHERE task_id = ?`, e.taskID).Scan(&retryCount, &maxRetries)
		nextState := "QUEUED"
		errMsg := "lease expired on worker " + e.workerID
		if maxRetries > 0 && retryCount >= maxRetries {
			nextState = "FAILED"
			errMsg = fmt.Sprintf("lease expired on worker %s (max retries %d exhausted)", e.workerID, maxRetries)
		}
		_, err = tx.ExecContext(ctx, `
UPDATE tasks SET state = ?, assigned_worker_id = '', lease_expires_at = NULL, session_id = '',
retry_count = retry_count + 1, last_error = ?, updated_at = ?
WHERE task_id = ?`, nextState, errMsg, formatTime(now), e.taskID)
		if err != nil {
			return nil, err
		}
		_, _ = tx.ExecContext(ctx, `
INSERT INTO task_events (task_id, event_type, actor, payload, created_at)
VALUES (?, 'LEASE_EXPIRED', 'hub', ?, ?)`,
			e.taskID, mustJSON(map[string]any{"worker_id": e.workerID, "next_state": nextState, "retry_count": retryCount + 1}), formatTime(now))
	}

	// Also mark idle workers OFFLINE if heartbeat is stale (> 2 minutes).
	staleCutoff := now.Add(-2 * time.Minute)
	_, _ = tx.ExecContext(ctx, `
UPDATE workers SET status = 'OFFLINE'
WHERE status = 'ONLINE' AND last_heartbeat <= ?`, formatTime(staleCutoff))

	if err := tx.Commit(); err != nil {
		return nil, err
	}

	out := make([]protocol.Task, 0, len(list))
	for _, e := range list {
		if t, err := s.GetTask(ctx, e.taskID); err == nil {
			out = append(out, *t)
		}
	}
	return out, nil
}

// --- Steer Queue (FR-20) ---

func (s *Store) EnqueueSteer(ctx context.Context, taskID, targetWorkerID, sender, message string) (*protocol.SteerMessage, error) {
	now := time.Now().UTC()
	res, err := s.db.ExecContext(ctx, `
INSERT INTO steer_messages (task_id, target_worker_id, sender, message, created_at)
VALUES (?, ?, ?, ?, ?)`, taskID, targetWorkerID, sender, message, formatTime(now))
	if err != nil {
		return nil, err
	}
	id, _ := res.LastInsertId()
	_ = s.AppendEvent(ctx, taskID, "STEER_ENQUEUED", sender, mustJSON(map[string]any{"steer_id": id, "message": message}))
	return &protocol.SteerMessage{
		ID:             id,
		TaskID:         taskID,
		TargetWorkerID: targetWorkerID,
		Sender:         sender,
		Message:        message,
		CreatedAt:      now,
	}, nil
}

func (s *Store) GetPendingSteers(ctx context.Context, taskID string) ([]protocol.SteerMessage, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT id, task_id, target_worker_id, sender, message, delivered_at, acked_at, created_at
FROM steer_messages
WHERE task_id = ? AND acked_at IS NULL
ORDER BY id ASC`, taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []protocol.SteerMessage{}
	for rows.Next() {
		var (
			m           protocol.SteerMessage
			deliveredAt sql.NullString
			ackedAt     sql.NullString
			createdAt   string
		)
		if err := rows.Scan(&m.ID, &m.TaskID, &m.TargetWorkerID, &m.Sender, &m.Message, &deliveredAt, &ackedAt, &createdAt); err != nil {
			return nil, err
		}
		m.DeliveredAt = parseTimePtr(deliveredAt)
		m.AckedAt = parseTimePtr(ackedAt)
		m.CreatedAt = parseTime(createdAt)
		out = append(out, m)
	}
	return out, rows.Err()
}

func (s *Store) MarkSteerDelivered(ctx context.Context, steerID int64) error {
	_, err := s.db.ExecContext(ctx, `UPDATE steer_messages SET delivered_at = ? WHERE id = ? AND delivered_at IS NULL`,
		formatTime(time.Now().UTC()), steerID)
	return err
}

func (s *Store) AckSteer(ctx context.Context, steerID int64, workerID string) error {
	now := time.Now().UTC()
	res, err := s.db.ExecContext(ctx, `
UPDATE steer_messages SET acked_at = ?, delivered_at = COALESCE(delivered_at, ?)
WHERE id = ?`, formatTime(now), formatTime(now), steerID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	var taskID string
	_ = s.db.QueryRowContext(ctx, `SELECT task_id FROM steer_messages WHERE id = ?`, steerID).Scan(&taskID)
	if taskID != "" {
		_ = s.AppendEvent(ctx, taskID, "STEER_ACKED", workerID, mustJSON(map[string]any{"steer_id": steerID}))
	}
	return nil
}

// --- Events ---

func (s *Store) AppendEvent(ctx context.Context, taskID, eventType, actor, payload string) error {
	_, err := s.db.ExecContext(ctx, `
INSERT INTO task_events (task_id, event_type, actor, payload, created_at)
VALUES (?, ?, ?, ?, ?)`, taskID, eventType, actor, payload, formatTime(time.Now().UTC()))
	return err
}

func (s *Store) ListTaskEvents(ctx context.Context, taskID string) ([]protocol.TaskEvent, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT id, task_id, event_type, actor, payload, created_at
FROM task_events WHERE task_id = ? ORDER BY id ASC`, taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []protocol.TaskEvent{}
	for rows.Next() {
		var e protocol.TaskEvent
		var ts string
		if err := rows.Scan(&e.ID, &e.TaskID, &e.EventType, &e.Actor, &e.Payload, &ts); err != nil {
			return nil, err
		}
		e.CreatedAt = parseTime(ts)
		out = append(out, e)
	}
	return out, rows.Err()
}

func depsSatisfiedTx(ctx context.Context, tx *sql.Tx, deps []string) bool {
	for _, depID := range deps {
		var st string
		if err := tx.QueryRowContext(ctx, `SELECT state FROM tasks WHERE task_id = ?`, depID).Scan(&st); err != nil {
			return false
		}
		if protocol.TaskState(st) != protocol.TaskStateMerged {
			return false
		}
	}
	return true
}

// PropagateFailedDependencies marks any QUEUED task as FAILED if one of its upstream dependencies FAILED or was CANCELLED.
func (s *Store) PropagateFailedDependencies(ctx context.Context) (int, error) {
	tasks, err := s.ListTasks(ctx)
	if err != nil {
		return 0, err
	}
	stateByID := make(map[string]protocol.TaskState, len(tasks))
	for _, t := range tasks {
		stateByID[t.ID] = t.State
	}

	failedCount := 0
	// Loop until fixed point so multi-hop chains propagate in one sweep.
	for {
		progressed := false
		for _, t := range tasks {
			if stateByID[t.ID] != protocol.TaskStateQueued || len(t.DependsOn) == 0 {
				continue
			}
			for _, depID := range t.DependsOn {
				dst := stateByID[depID]
				if dst == protocol.TaskStateFailed || dst == protocol.TaskStateCancelled {
					reason := fmt.Sprintf("upstream dependency %s ended in %s", depID, dst)
					if _, err := s.TransitionTask(ctx, t.ID, protocol.TaskStateFailed, "dag-scheduler", reason); err == nil {
						stateByID[t.ID] = protocol.TaskStateFailed
						failedCount++
						progressed = true
					}
					break
				}
			}
		}
		if !progressed {
			break
		}
	}
	return failedCount, nil
}

// GetRuntimeConfig returns the active default repo/repo_url/base_branch/default_tags stored in SQLite.
func (s *Store) GetRuntimeConfig(ctx context.Context) (protocol.RuntimeConfig, error) {
	cfg := protocol.RuntimeConfig{DefaultTags: []string{}}
	rows, err := s.db.QueryContext(ctx, `SELECT key, value FROM kv_config`)
	if err != nil {
		return cfg, err
	}
	defer rows.Close()
	for rows.Next() {
		var k, v string
		if rows.Scan(&k, &v) == nil {
			switch k {
			case "repo":
				cfg.Repo = v
			case "repo_url":
				cfg.RepoURL = v
			case "base_branch":
				cfg.BaseBranch = v
			case "default_tags":
				var tags []string
				if json.Unmarshal([]byte(v), &tags) == nil {
					cfg.DefaultTags = tags
				}
			case "default_model":
				cfg.DefaultModel = v
			case "fallback_order":
				var order []string
				if json.Unmarshal([]byte(v), &order) == nil {
					cfg.FallbackOrder = order
				}
			case "max_spend_usd":
				_ = json.Unmarshal([]byte(v), &cfg.MaxSpendUSD)
			case "spent_usd":
				_ = json.Unmarshal([]byte(v), &cfg.SpentUSD)
			case "max_tokens":
				_ = json.Unmarshal([]byte(v), &cfg.MaxTokens)
			case "input_tokens":
				_ = json.Unmarshal([]byte(v), &cfg.InputTokens)
			case "output_tokens":
				_ = json.Unmarshal([]byte(v), &cfg.OutputTokens)
			case "routing_policy":
				cfg.RoutingPolicy = v
			case "issue_intake_label":
				cfg.IssueIntakeLabel = v
			}
		}
	}
	return cfg, rows.Err()
}

// SetRuntimeConfig persists active default repo/repo_url/base_branch/default_tags.
func (s *Store) SetRuntimeConfig(ctx context.Context, cfg protocol.RuntimeConfig) (protocol.RuntimeConfig, error) {
	upsert := func(k, v string) error {
		_, err := s.db.ExecContext(ctx, `
INSERT INTO kv_config (key, value) VALUES (?, ?)
ON CONFLICT(key) DO UPDATE SET value = excluded.value`, k, v)
		return err
	}
	if cfg.Repo != "" {
		if err := upsert("repo", cfg.Repo); err != nil {
			return cfg, err
		}
		if cfg.RepoURL == "" {
			_ = upsert("repo_url", "https://github.com/"+strings.Trim(cfg.Repo, "/")+".git")
		}
	}
	if cfg.RepoURL != "" {
		if err := upsert("repo_url", cfg.RepoURL); err != nil {
			return cfg, err
		}
	}
	if cfg.BaseBranch != "" {
		if err := upsert("base_branch", cfg.BaseBranch); err != nil {
			return cfg, err
		}
	}
	if cfg.DefaultTags != nil {
		clean := make([]string, 0, len(cfg.DefaultTags))
		seen := make(map[string]bool)
		for _, t := range cfg.DefaultTags {
			t = strings.TrimSpace(t)
			k := strings.ToLower(t)
			if t != "" && !seen[k] {
				seen[k] = true
				clean = append(clean, t)
			}
		}
		if err := upsert("default_tags", mustJSON(clean)); err != nil {
			return cfg, err
		}
	}
	if cfg.DefaultModel != "" {
		if err := upsert("default_model", strings.TrimSpace(cfg.DefaultModel)); err != nil {
			return cfg, err
		}
	}
	if cfg.FallbackOrder != nil {
		if err := upsert("fallback_order", mustJSON(cfg.FallbackOrder)); err != nil {
			return cfg, err
		}
	}
	if cfg.MaxSpendUSD > 0 {
		if err := upsert("max_spend_usd", fmt.Sprintf("%.6f", cfg.MaxSpendUSD)); err != nil {
			return cfg, err
		}
	}
	if cfg.MaxTokens > 0 {
		if err := upsert("max_tokens", fmt.Sprintf("%d", cfg.MaxTokens)); err != nil {
			return cfg, err
		}
	}
	if cfg.RoutingPolicy != "" {
		if err := upsert("routing_policy", strings.ToLower(strings.TrimSpace(cfg.RoutingPolicy))); err != nil {
			return cfg, err
		}
	}
	if cfg.IssueIntakeLabel != "" {
		if err := upsert("issue_intake_label", strings.TrimSpace(cfg.IssueIntakeLabel)); err != nil {
			return cfg, err
		}
	}
	return s.GetRuntimeConfig(ctx)
}
