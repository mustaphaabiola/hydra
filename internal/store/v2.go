package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/mustaphaabiola/hydra/internal/protocol"
)

// ErrFileReserved is returned when ReserveFiles conflicts with another active lock.
var ErrFileReserved = errors.New("file path already reserved")

// UpdateWorkerConfig updates a worker's live model, profile, subscription tier, tags, and/or spend/token limits.
func (s *Store) UpdateWorkerConfig(ctx context.Context, workerID string, req protocol.WorkerConfigUpdateRequest) (*protocol.Worker, error) {
	w, err := s.GetWorker(ctx, workerID)
	if err != nil {
		return nil, err
	}
	model := w.Model
	if req.Model != nil {
		model = strings.TrimSpace(*req.Model)
	}
	profile := w.Profile
	if req.Profile != nil {
		profile = strings.TrimSpace(*req.Profile)
	}
	subTier := w.SubscriptionTier
	if req.SubscriptionTier != nil {
		subTier = strings.TrimSpace(*req.SubscriptionTier)
	}
	tags := w.Tags
	if req.Tags != nil {
		tags = req.Tags
	}
	maxSpend := w.MaxSpendUSD
	if req.MaxSpendUSD != nil {
		maxSpend = *req.MaxSpendUSD
	}
	maxTokens := w.MaxTokens
	if req.MaxTokens != nil {
		maxTokens = *req.MaxTokens
	}
	if _, err := s.db.ExecContext(ctx, `
UPDATE workers SET model = ?, profile = ?, subscription_tier = ?, tags = ?, max_spend_usd = ?, max_tokens = ? WHERE worker_id = ?`,
		model, profile, subTier, mustJSON(tags), maxSpend, maxTokens, workerID); err != nil {
		return nil, err
	}
	return s.GetWorker(ctx, workerID)
}

// RecordSpend increments cumulative spend for a task, worker, and the global Hub counter.
func (s *Store) RecordSpend(ctx context.Context, taskID, workerID string, costUSD float64) error {
	if costUSD <= 0 {
		return nil
	}
	if taskID != "" {
		_, _ = s.db.ExecContext(ctx, `UPDATE tasks SET spent_usd = spent_usd + ? WHERE task_id = ?`, costUSD, taskID)
	}
	if workerID != "" {
		_, _ = s.db.ExecContext(ctx, `UPDATE workers SET spent_usd = spent_usd + ? WHERE worker_id = ?`, costUSD, workerID)
	}
	rc, _ := s.GetRuntimeConfig(ctx)
	total := rc.SpentUSD + costUSD
	_, _ = s.db.ExecContext(ctx, `
INSERT INTO kv_config (key, value) VALUES ('spent_usd', ?)
ON CONFLICT(key) DO UPDATE SET value = excluded.value`, strconv.FormatFloat(total, 'f', 6, 64))
	return nil
}

// AdvanceTaskFallback shifts a task's active required_tags to the next fallback engine/tags on quota/cooldown failure.
// Returns (true, newTags, nil) if fallback was applied.
func (s *Store) AdvanceTaskFallback(ctx context.Context, taskID, failedCLI string, globalFallbackOrder []string) (bool, []string, error) {
	t, err := s.GetTask(ctx, taskID)
	if err != nil {
		return false, nil, err
	}

	var nextTags []string
	nextIdx := t.FallbackIndex
	if len(t.FallbackTags) > 0 && t.FallbackIndex < len(t.FallbackTags) {
		nextTags = append([]string(nil), t.FallbackTags[t.FallbackIndex]...)
		nextIdx = t.FallbackIndex + 1
	} else if len(globalFallbackOrder) > 0 {
		// Pick the next engine in globalFallbackOrder after failedCLI.
		failedLow := strings.ToLower(strings.TrimSpace(failedCLI))
		start := 0
		for i, c := range globalFallbackOrder {
			if strings.EqualFold(c, failedLow) {
				start = i + 1
				break
			}
		}
		if start < len(globalFallbackOrder) {
			nextCLI := globalFallbackOrder[start]
			// Preserve non-CLI tags (like host/reviewer) while swapping the CLI tag.
			curTags := t.ActiveRequiredTags()
			known := map[string]bool{"codex": true, "claude": true, "agy": true, "generic": true}
			for _, tg := range curTags {
				if !known[strings.ToLower(tg)] {
					nextTags = append(nextTags, tg)
				}
			}
			nextTags = append([]string{nextCLI}, nextTags...)
			nextIdx++
		}
	}

	if len(nextTags) == 0 {
		return false, nil, nil
	}

	// Update pipeline active stage tags + task required_tags.
	pipeline := t.Pipeline
	if t.CurrentStage >= 0 && t.CurrentStage < len(pipeline) {
		pipeline[t.CurrentStage].RequiredTags = nextTags
	}
	now := time.Now().UTC()
	_, err = s.db.ExecContext(ctx, `
UPDATE tasks SET required_tags = ?, pipeline = ?, fallback_index = ?, session_id = '', updated_at = ?
WHERE task_id = ?`, mustJSON(nextTags), mustJSON(pipeline), nextIdx, formatTime(now), taskID)
	if err != nil {
		return false, nil, err
	}
	_ = s.AppendEvent(ctx, taskID, "ENGINE_FALLBACK", "scheduler", mustJSON(map[string]any{
		"failed_cli": failedCLI,
		"next_tags":  nextTags,
	}))
	return true, nextTags, nil
}

// ReassignTask updates a task's tags/model and re-queues it (for human intervention).
func (s *Store) ReassignTask(ctx context.Context, taskID string, tags []string, model string) (*protocol.Task, error) {
	t, err := s.GetTask(ctx, taskID)
	if err != nil {
		return nil, err
	}
	pipeline := t.Pipeline
	if len(tags) > 0 && t.CurrentStage >= 0 && t.CurrentStage < len(pipeline) {
		pipeline[t.CurrentStage].RequiredTags = tags
	}
	if len(tags) == 0 {
		tags = t.RequiredTags
	}
	if model == "" {
		model = t.Model
	}
	now := time.Now().UTC()
	if t.AssignedWorkerID != "" {
		_, _ = s.db.ExecContext(ctx, `UPDATE workers SET current_task_id = '', status = CASE WHEN status = 'BUSY' THEN 'ONLINE' ELSE status END WHERE worker_id = ? AND current_task_id = ?`, t.AssignedWorkerID, taskID)
	}
	_, err = s.db.ExecContext(ctx, `
UPDATE tasks
SET required_tags = ?, pipeline = ?, model = ?, state = ?, assigned_worker_id = '', lease_expires_at = NULL, session_id = '', updated_at = ?
WHERE task_id = ?`, mustJSON(tags), mustJSON(pipeline), model, string(protocol.TaskStateQueued), formatTime(now), taskID)
	if err != nil {
		return nil, err
	}
	_ = s.AppendEvent(ctx, taskID, "HUMAN_REASSIGN", "human", mustJSON(map[string]any{"tags": tags, "model": model}))
	return s.GetTask(ctx, taskID)
}

// UpdateTaskMergeAndDeployment updates merge_commit_sha and/or deployment_status on a task.
func (s *Store) UpdateTaskMergeAndDeployment(ctx context.Context, taskID, mergeSHA, deployStatus string) error {
	now := time.Now().UTC()
	if mergeSHA != "" {
		if _, err := s.db.ExecContext(ctx, `UPDATE tasks SET merge_commit_sha = ?, updated_at = ? WHERE task_id = ?`, mergeSHA, formatTime(now), taskID); err != nil {
			return err
		}
	}
	if deployStatus != "" {
		if _, err := s.db.ExecContext(ctx, `UPDATE tasks SET deployment_status = ?, updated_at = ? WHERE task_id = ?`, deployStatus, formatTime(now), taskID); err != nil {
			return err
		}
	}
	return nil
}

// --- File Reservations (.vibe/ownership) ---

func normalizeResPath(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	p = filepath.ToSlash(filepath.Clean(p))
	p = strings.TrimPrefix(p, "./")
	return p
}

func pathsOverlap(a, b string) bool {
	if a == b {
		return true
	}
	if strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/") {
		return true
	}
	// Support glob patterns like internal/hub/*.go
	if strings.ContainsAny(a, "*?[") {
		if ok, _ := filepath.Match(a, b); ok {
			return true
		}
	}
	if strings.ContainsAny(b, "*?[") {
		if ok, _ := filepath.Match(b, a); ok {
			return true
		}
	}
	return false
}

func hasReservationConflict(taskID string, targetFiles []string, active []protocol.FileReservation) bool {
	for _, raw := range targetFiles {
		p := normalizeResPath(raw)
		if p == "" {
			continue
		}
		for _, r := range active {
			if r.TaskID != taskID && pathsOverlap(p, r.Path) {
				return true
			}
		}
	}
	return false
}

// ReserveFiles atomically reserves one or more file/directory paths for a task/worker.
func (s *Store) ReserveFiles(ctx context.Context, req protocol.ReserveFilesRequest) ([]protocol.FileReservation, error) {
	if req.TaskID == "" || len(req.Paths) == 0 {
		return nil, errors.New("task_id and paths are required")
	}
	ttl := time.Duration(req.TTLSeconds) * time.Second
	if ttl <= 0 {
		ttl = 30 * time.Minute
	}
	now := time.Now().UTC()
	exp := now.Add(ttl)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	// Purge expired reservations first.
	_, _ = tx.ExecContext(ctx, `DELETE FROM file_reservations WHERE expires_at <= ?`, formatTime(now))

	// Load remaining active reservations to check overlap.
	rows, err := tx.QueryContext(ctx, `SELECT path, worker_id, task_id, expires_at, created_at FROM file_reservations`)
	if err != nil {
		return nil, err
	}
	var existing []protocol.FileReservation
	for rows.Next() {
		var r protocol.FileReservation
		var expS, crS string
		if rows.Scan(&r.Path, &r.WorkerID, &r.TaskID, &expS, &crS) == nil {
			r.ExpiresAt = parseTime(expS)
			r.CreatedAt = parseTime(crS)
			existing = append(existing, r)
		}
	}
	_ = rows.Close()

	cleanPaths := make([]string, 0, len(req.Paths))
	for _, raw := range req.Paths {
		p := normalizeResPath(raw)
		if p == "" {
			continue
		}
		for _, ex := range existing {
			if ex.TaskID != req.TaskID && pathsOverlap(p, ex.Path) {
				return nil, fmt.Errorf("%w: %q overlaps with %q held by task %s (%s)", ErrFileReserved, p, ex.Path, ex.TaskID, ex.WorkerID)
			}
		}
		cleanPaths = append(cleanPaths, p)
	}

	out := make([]protocol.FileReservation, 0, len(cleanPaths))
	for _, p := range cleanPaths {
		_, err := tx.ExecContext(ctx, `
INSERT INTO file_reservations (path, worker_id, task_id, expires_at, created_at)
VALUES (?, ?, ?, ?, ?)
ON CONFLICT(path) DO UPDATE SET worker_id = excluded.worker_id, task_id = excluded.task_id, expires_at = excluded.expires_at`,
			p, req.WorkerID, req.TaskID, formatTime(exp), formatTime(now))
		if err != nil {
			return nil, err
		}
		out = append(out, protocol.FileReservation{
			Path:      p,
			WorkerID:  req.WorkerID,
			TaskID:    req.TaskID,
			ExpiresAt: exp,
			CreatedAt: now,
		})
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return out, nil
}

// ReleaseFiles releases all file reservations held by taskID (or specific paths if provided).
func (s *Store) ReleaseFiles(ctx context.Context, taskID string, paths []string) error {
	if len(paths) == 0 {
		_, err := s.db.ExecContext(ctx, `DELETE FROM file_reservations WHERE task_id = ?`, taskID)
		return err
	}
	for _, raw := range paths {
		p := normalizeResPath(raw)
		if p != "" {
			_, _ = s.db.ExecContext(ctx, `DELETE FROM file_reservations WHERE task_id = ? AND path = ?`, taskID, p)
		}
	}
	return nil
}

// ListFileReservations returns all non-expired file reservations.
func (s *Store) ListFileReservations(ctx context.Context) ([]protocol.FileReservation, error) {
	now := time.Now().UTC()
	_, _ = s.db.ExecContext(ctx, `DELETE FROM file_reservations WHERE expires_at <= ?`, formatTime(now))
	rows, err := s.db.QueryContext(ctx, `SELECT path, worker_id, task_id, expires_at, created_at FROM file_reservations ORDER BY path ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []protocol.FileReservation{}
	for rows.Next() {
		var r protocol.FileReservation
		var expS, crS string
		if err := rows.Scan(&r.Path, &r.WorkerID, &r.TaskID, &expS, &crS); err != nil {
			return nil, err
		}
		r.ExpiresAt = parseTime(expS)
		r.CreatedAt = parseTime(crS)
		out = append(out, r)
	}
	return out, rows.Err()
}

// --- Peer Messaging (.vibe/messages) ---

func (s *Store) SendPeerMessage(ctx context.Context, req protocol.SendPeerMessageRequest) (*protocol.PeerMessage, error) {
	if strings.TrimSpace(req.Body) == "" {
		return nil, errors.New("message body is required")
	}
	from := strings.TrimSpace(req.From)
	if from == "" {
		from = "commander"
	}
	to := strings.TrimSpace(req.To)
	if to == "" {
		to = "*"
	}
	now := time.Now().UTC()
	wakeReq := 0
	if req.Wake {
		wakeReq = 1
	}
	source := strings.TrimSpace(req.Source)
	res, err := s.db.ExecContext(ctx, `
INSERT INTO peer_messages (from_agent, source, to_agent, topic, reply_to_id, body, wake_requested, woken, created_at)
VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?)`, from, source, to, strings.TrimSpace(req.Topic), req.ReplyToID, req.Body, wakeReq, formatTime(now))
	if err != nil {
		return nil, err
	}
	id, _ := res.LastInsertId()
	return &protocol.PeerMessage{
		ID:            id,
		From:          from,
		Source:        source,
		To:            to,
		Topic:         strings.TrimSpace(req.Topic),
		ReplyToID:     req.ReplyToID,
		Body:          req.Body,
		WakeRequested: req.Wake,
		CreatedAt:     now,
	}, nil
}

func (s *Store) SetPeerMessageWoken(ctx context.Context, msgID int64, woken bool) error {
	val := 0
	if woken {
		val = 1
	}
	_, err := s.db.ExecContext(ctx, `UPDATE peer_messages SET woken = ? WHERE id = ?`, val, msgID)
	return err
}

func (s *Store) ListPeerMessages(ctx context.Context, to string, unconsumedOnly bool, limit int) ([]protocol.PeerMessage, error) {
	return s.ListPeerMessagesFiltered(ctx, to, "", unconsumedOnly, limit)
}

func (s *Store) ListPeerMessagesFiltered(ctx context.Context, to, topic string, unconsumedOnly bool, limit int) ([]protocol.PeerMessage, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	var q strings.Builder
	var args []any
	q.WriteString(`SELECT id, from_agent, source, to_agent, topic, reply_to_id, body, wake_requested, woken, created_at, consumed_at, consumed_by FROM peer_messages WHERE 1=1`)
	if to != "" {
		q.WriteString(` AND (to_agent = ? OR to_agent = '*')`)
		args = append(args, to)
	}
	if topic != "" {
		q.WriteString(` AND LOWER(topic) = LOWER(?)`)
		args = append(args, strings.TrimSpace(topic))
	}
	if unconsumedOnly {
		q.WriteString(` AND consumed_at IS NULL`)
	}
	q.WriteString(` ORDER BY id DESC LIMIT ?`)
	args = append(args, limit)

	rows, err := s.db.QueryContext(ctx, q.String(), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []protocol.PeerMessage{}
	for rows.Next() {
		var m protocol.PeerMessage
		var wakeReq, woken int
		var crS string
		var consS sql.NullString
		if err := rows.Scan(&m.ID, &m.From, &m.Source, &m.To, &m.Topic, &m.ReplyToID, &m.Body, &wakeReq, &woken, &crS, &consS, &m.ConsumedBy); err != nil {
			return nil, err
		}
		m.WakeRequested = wakeReq != 0
		m.Woken = woken != 0
		m.CreatedAt = parseTime(crS)
		m.ConsumedAt = parseTimePtr(consS)
		out = append(out, m)
	}
	return out, rows.Err()
}

func (s *Store) AckPeerMessage(ctx context.Context, msgID int64, consumer string) error {
	now := time.Now().UTC()
	res, err := s.db.ExecContext(ctx, `
UPDATE peer_messages SET consumed_at = ?, consumed_by = ? WHERE id = ?`, formatTime(now), consumer, msgID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

// --- Worker Diagnostic Events (.vibe/logs/worker-events.json) ---

const maxWorkerEventsPerWorker = 200

func (s *Store) RecordWorkerEvent(ctx context.Context, workerID, kind, taskID, message string) (*protocol.WorkerEvent, error) {
	workerID = strings.TrimSpace(workerID)
	kind = strings.TrimSpace(kind)
	if workerID == "" || kind == "" {
		return nil, errors.New("worker_id and kind are required")
	}
	now := time.Now().UTC()
	res, err := s.db.ExecContext(ctx, `
INSERT INTO worker_events (worker_id, kind, task_id, message, created_at)
VALUES (?, ?, ?, ?, ?)`, workerID, kind, strings.TrimSpace(taskID), message, formatTime(now))
	if err != nil {
		return nil, err
	}
	id, _ := res.LastInsertId()
	// Keep at most maxWorkerEventsPerWorker rows per worker so SQLite stays bounded.
	_, _ = s.db.ExecContext(ctx, `
DELETE FROM worker_events
WHERE worker_id = ? AND id NOT IN (
	SELECT id FROM worker_events WHERE worker_id = ? ORDER BY id DESC LIMIT ?
)`, workerID, workerID, maxWorkerEventsPerWorker)
	return &protocol.WorkerEvent{
		ID:        id,
		WorkerID:  workerID,
		Kind:      kind,
		TaskID:    strings.TrimSpace(taskID),
		Message:   message,
		CreatedAt: now,
	}, nil
}

func (s *Store) ListWorkerEvents(ctx context.Context, workerID string, limit int) ([]protocol.WorkerEvent, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	var q strings.Builder
	var args []any
	q.WriteString(`SELECT id, worker_id, kind, task_id, message, created_at FROM worker_events WHERE 1=1`)
	if w := strings.TrimSpace(workerID); w != "" {
		q.WriteString(` AND worker_id = ?`)
		args = append(args, w)
	}
	q.WriteString(` ORDER BY id DESC LIMIT ?`)
	args = append(args, limit)

	rows, err := s.db.QueryContext(ctx, q.String(), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []protocol.WorkerEvent{}
	for rows.Next() {
		var e protocol.WorkerEvent
		var crS string
		if err := rows.Scan(&e.ID, &e.WorkerID, &e.Kind, &e.TaskID, &e.Message, &crS); err != nil {
			return nil, err
		}
		e.CreatedAt = parseTime(crS)
		out = append(out, e)
	}
	return out, rows.Err()
}

// --- Persistent Shared Knowledge & Architectural Decisions (.vibe/knowledge) ---

func (s *Store) PutKnowledge(ctx context.Context, req protocol.PutKnowledgeRequest) (*protocol.KnowledgeEntry, error) {
	key := strings.TrimSpace(req.Key)
	if key == "" {
		return nil, errors.New("key is required")
	}
	author := strings.TrimSpace(req.Author)
	if author == "" {
		author = "commander"
	}
	category := strings.ToLower(strings.TrimSpace(req.Category))
	if category == "" {
		category = "fact"
	}
	status := strings.ToUpper(strings.TrimSpace(req.Status))
	if status == "" {
		status = "ACCEPTED"
	}
	tags := req.Tags
	if tags == nil {
		tags = []string{}
	}
	now := time.Now().UTC()
	_, err := s.db.ExecContext(ctx, `
INSERT INTO shared_knowledge (key, value, category, status, tags, rationale, supersedes, task_id, repo, author, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(key) DO UPDATE SET
	value = excluded.value,
	category = excluded.category,
	status = excluded.status,
	tags = excluded.tags,
	rationale = excluded.rationale,
	supersedes = excluded.supersedes,
	task_id = excluded.task_id,
	repo = excluded.repo,
	author = excluded.author,
	updated_at = excluded.updated_at`,
		key, req.Value, category, status, mustJSON(tags), req.Rationale, req.Supersedes, req.TaskID, req.Repo, author, formatTime(now))
	if err != nil {
		return nil, err
	}
	// If this ADR supersedes an earlier decision, automatically mark the superseded entry as SUPERSEDED.
	if sup := strings.TrimSpace(req.Supersedes); sup != "" && sup != key {
		_, _ = s.db.ExecContext(ctx, `UPDATE shared_knowledge SET status = 'SUPERSEDED', updated_at = ? WHERE key = ?`, formatTime(now), sup)
	}
	return &protocol.KnowledgeEntry{
		Key:        key,
		Value:      req.Value,
		Category:   category,
		Status:     status,
		Tags:       tags,
		Rationale:  req.Rationale,
		Supersedes: req.Supersedes,
		TaskID:     req.TaskID,
		Repo:       req.Repo,
		Author:     author,
		UpdatedAt:  now,
	}, nil
}

func (s *Store) ListKnowledge(ctx context.Context) ([]protocol.KnowledgeEntry, error) {
	return s.SearchKnowledge(ctx, "", "", "", "")
}

func (s *Store) SearchKnowledge(ctx context.Context, category, status, tag, query string) ([]protocol.KnowledgeEntry, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT key, value, category, status, tags, rationale, supersedes, task_id, repo, author, updated_at
FROM shared_knowledge ORDER BY key ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	catLow := strings.ToLower(strings.TrimSpace(category))
	statUp := strings.ToUpper(strings.TrimSpace(status))
	tagLow := strings.ToLower(strings.TrimSpace(tag))
	qLow := strings.ToLower(strings.TrimSpace(query))

	out := []protocol.KnowledgeEntry{}
	for rows.Next() {
		var k protocol.KnowledgeEntry
		var tagsJSON, uS string
		if err := rows.Scan(&k.Key, &k.Value, &k.Category, &k.Status, &tagsJSON, &k.Rationale, &k.Supersedes, &k.TaskID, &k.Repo, &k.Author, &uS); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(tagsJSON), &k.Tags)
		k.UpdatedAt = parseTime(uS)

		if catLow != "" && strings.ToLower(k.Category) != catLow {
			continue
		}
		if statUp != "" && strings.ToUpper(k.Status) != statUp {
			continue
		}
		if tagLow != "" {
			found := false
			for _, t := range k.Tags {
				if strings.EqualFold(t, tagLow) {
					found = true
					break
				}
			}
			if !found {
				continue
			}
		}
		if qLow != "" {
			hay := strings.ToLower(k.Key + " " + k.Value + " " + k.Rationale + " " + strings.Join(k.Tags, " "))
			if !strings.Contains(hay, qLow) {
				continue
			}
		}
		out = append(out, k)
	}
	return out, rows.Err()
}

func (s *Store) DeleteKnowledge(ctx context.Context, key string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM shared_knowledge WHERE key = ?`, strings.TrimSpace(key))
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

// --- Cross-Provider Conversation Transcripts (.vibe/transcripts) ---

func (s *Store) AppendTranscript(ctx context.Context, taskID, provider, role, content string) error {
	if taskID == "" || strings.TrimSpace(content) == "" {
		return nil
	}
	now := time.Now().UTC()
	_, err := s.db.ExecContext(ctx, `
INSERT INTO task_transcripts (task_id, provider, role, content, created_at)
VALUES (?, ?, ?, ?, ?)`, taskID, provider, role, content, formatTime(now))
	return err
}

func (s *Store) ListTranscript(ctx context.Context, taskID string) ([]protocol.TranscriptEntry, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT id, task_id, provider, role, content, created_at
FROM task_transcripts WHERE task_id = ? ORDER BY id ASC`, taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []protocol.TranscriptEntry{}
	for rows.Next() {
		var e protocol.TranscriptEntry
		var crS string
		if err := rows.Scan(&e.ID, &e.TaskID, &e.Provider, &e.Role, &e.Content, &crS); err != nil {
			return nil, err
		}
		e.CreatedAt = parseTime(crS)
		out = append(out, e)
	}
	return out, rows.Err()
}

// --- Event-Driven Workflow Rules ---

func (s *Store) CreateWorkflowRule(ctx context.Context, rule protocol.WorkflowRule) (*protocol.WorkflowRule, error) {
	if strings.TrimSpace(rule.EventType) == "" || strings.TrimSpace(rule.Action) == "" {
		return nil, errors.New("event_type and action are required")
	}
	if strings.TrimSpace(rule.Name) == "" {
		rule.Name = rule.EventType + "->" + rule.Action
	}
	tags := rule.TargetTags
	if tags == nil {
		tags = []string{}
	}
	now := time.Now().UTC()
	res, err := s.db.ExecContext(ctx, `
INSERT INTO workflow_rules (name, event_type, target_worker, target_tags, action, prompt_template, created_at)
VALUES (?, ?, ?, ?, ?, ?, ?)`,
		rule.Name, strings.ToUpper(strings.TrimSpace(rule.EventType)), rule.TargetWorker, mustJSON(tags), rule.Action, rule.PromptTemplate, formatTime(now))
	if err != nil {
		return nil, err
	}
	id, _ := res.LastInsertId()
	rule.ID = id
	rule.EventType = strings.ToUpper(strings.TrimSpace(rule.EventType))
	rule.TargetTags = tags
	rule.CreatedAt = now
	return &rule, nil
}

func (s *Store) ListWorkflowRules(ctx context.Context, eventType string) ([]protocol.WorkflowRule, error) {
	var rows *sql.Rows
	var err error
	if eventType != "" {
		rows, err = s.db.QueryContext(ctx, `
SELECT id, name, event_type, target_worker, target_tags, action, prompt_template, created_at
FROM workflow_rules WHERE event_type = ? ORDER BY id ASC`, strings.ToUpper(strings.TrimSpace(eventType)))
	} else {
		rows, err = s.db.QueryContext(ctx, `
SELECT id, name, event_type, target_worker, target_tags, action, prompt_template, created_at
FROM workflow_rules ORDER BY id ASC`)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []protocol.WorkflowRule{}
	for rows.Next() {
		var r protocol.WorkflowRule
		var tagsJSON, crS string
		if err := rows.Scan(&r.ID, &r.Name, &r.EventType, &r.TargetWorker, &tagsJSON, &r.Action, &r.PromptTemplate, &crS); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(tagsJSON), &r.TargetTags)
		r.CreatedAt = parseTime(crS)
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Store) DeleteWorkflowRule(ctx context.Context, id int64) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM workflow_rules WHERE id = ?`, id)
	return err
}
