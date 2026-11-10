package store

import (
	"context"
	"encoding/json"
	"github.com/mustaphaabiola/hydra/internal/protocol"
	"strconv"
	"time"
)

// RecordCheckpoint persists a durable git checkpoint for a task and updates last_checkpoint_sha.
func (s *Store) RecordCheckpoint(ctx context.Context, cp protocol.TaskCheckpoint) (*protocol.TaskCheckpoint, error) {
	if cp.TaskID == "" || cp.CommitSHA == "" {
		return nil, nil
	}
	if cp.ChangedFiles == nil {
		cp.ChangedFiles = []string{}
	}
	now := time.Now().UTC()
	res, err := s.db.ExecContext(ctx, `
INSERT INTO task_checkpoints (task_id, worker_id, provider, branch, commit_sha, reason, summary, changed_files, created_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		cp.TaskID, cp.WorkerID, cp.Provider, cp.Branch, cp.CommitSHA, cp.Reason, cp.Summary, mustJSON(cp.ChangedFiles), formatTime(now))
	if err != nil {
		return nil, err
	}
	id, _ := res.LastInsertId()
	_, _ = s.db.ExecContext(ctx, `UPDATE tasks SET last_checkpoint_sha = ?, last_commit_sha = CASE WHEN ? != '' THEN ? ELSE last_commit_sha END, updated_at = ? WHERE task_id = ?`,
		cp.CommitSHA, cp.CommitSHA, cp.CommitSHA, formatTime(now), cp.TaskID)
	_ = s.AppendEvent(ctx, cp.TaskID, "CHECKPOINT_RECORDED", cp.WorkerID, mustJSON(map[string]any{
		"commit_sha": cp.CommitSHA,
		"reason":     cp.Reason,
		"branch":     cp.Branch,
	}))
	cp.ID = id
	cp.CreatedAt = now
	return &cp, nil
}

// ListCheckpoints returns all checkpoints recorded for a task in chronological order.
func (s *Store) ListCheckpoints(ctx context.Context, taskID string) ([]protocol.TaskCheckpoint, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT id, task_id, worker_id, provider, branch, commit_sha, reason, summary, changed_files, created_at
FROM task_checkpoints WHERE task_id = ? ORDER BY id ASC`, taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []protocol.TaskCheckpoint{}
	for rows.Next() {
		var cp protocol.TaskCheckpoint
		var filesJSON, crS string
		if err := rows.Scan(&cp.ID, &cp.TaskID, &cp.WorkerID, &cp.Provider, &cp.Branch, &cp.CommitSHA, &cp.Reason, &cp.Summary, &filesJSON, &crS); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(filesJSON), &cp.ChangedFiles)
		cp.CreatedAt = parseTime(crS)
		out = append(out, cp)
	}
	return out, rows.Err()
}

// RequeueForRetry atomically increments retry_count and re-queues a task if retries remain.
// Returns (requeued=true, task, nil) if re-queued, or (false, task, nil) if max_retries was exhausted.
func (s *Store) RequeueForRetry(ctx context.Context, taskID, workerID, reason string) (bool, *protocol.Task, error) {
	t, err := s.GetTask(ctx, taskID)
	if err != nil {
		return false, nil, err
	}
	if t.MaxRetries > 0 && t.RetryCount >= t.MaxRetries {
		return false, t, nil
	}
	now := time.Now().UTC()
	if workerID != "" {
		_, _ = s.db.ExecContext(ctx, `UPDATE workers SET current_task_id = '', status = CASE WHEN status = 'BUSY' THEN 'ONLINE' ELSE status END WHERE worker_id = ? AND current_task_id = ?`, workerID, taskID)
	}
	_, _ = s.db.ExecContext(ctx, `DELETE FROM file_reservations WHERE task_id = ?`, taskID)
	_, err = s.db.ExecContext(ctx, `
UPDATE tasks
SET state = 'QUEUED', assigned_worker_id = '', lease_expires_at = NULL, session_id = '',
    retry_count = retry_count + 1, last_error = ?, updated_at = ?
WHERE task_id = ?`, reason, formatTime(now), taskID)
	if err != nil {
		return false, nil, err
	}
	_ = s.AppendEvent(ctx, taskID, "CHECKPOINT_RETRY_REQUEUE", workerID, mustJSON(map[string]any{
		"retry_count": t.RetryCount + 1,
		"max_retries": t.MaxRetries,
		"reason":      reason,
		"checkpoint":  t.LastCheckpointSHA,
	}))
	updated, err := s.GetTask(ctx, taskID)
	return true, updated, err
}

// RecordUsage increments token consumption (input/output) and spend for a task, worker, and global config.
func (s *Store) RecordUsage(ctx context.Context, taskID, workerID string, costUSD float64, inputTokens, outputTokens int64) error {
	if costUSD > 0 {
		_ = s.RecordSpend(ctx, taskID, workerID, costUSD)
	}
	if inputTokens <= 0 && outputTokens <= 0 {
		return nil
	}
	if taskID != "" {
		_, _ = s.db.ExecContext(ctx, `UPDATE tasks SET input_tokens = input_tokens + ?, output_tokens = output_tokens + ? WHERE task_id = ?`,
			inputTokens, outputTokens, taskID)
	}
	if workerID != "" {
		_, _ = s.db.ExecContext(ctx, `UPDATE workers SET input_tokens = input_tokens + ?, output_tokens = output_tokens + ? WHERE worker_id = ?`,
			inputTokens, outputTokens, workerID)
	}
	rc, _ := s.GetRuntimeConfig(ctx)
	_, _ = s.db.ExecContext(ctx, `
INSERT INTO kv_config (key, value) VALUES ('input_tokens', ?)
ON CONFLICT(key) DO UPDATE SET value = excluded.value`, strconv.FormatInt(rc.InputTokens+inputTokens, 10))
	_, _ = s.db.ExecContext(ctx, `
INSERT INTO kv_config (key, value) VALUES ('output_tokens', ?)
ON CONFLICT(key) DO UPDATE SET value = excluded.value`, strconv.FormatInt(rc.OutputTokens+outputTokens, 10))
	return nil
}

// RecordWorkerOutcome increments tasks_completed or tasks_failed on a worker for health scoring.
func (s *Store) RecordWorkerOutcome(ctx context.Context, workerID string, succeeded bool) {
	if workerID == "" {
		return
	}
	if succeeded {
		_, _ = s.db.ExecContext(ctx, `UPDATE workers SET tasks_completed = tasks_completed + 1 WHERE worker_id = ?`, workerID)
	} else {
		_, _ = s.db.ExecContext(ctx, `UPDATE workers SET tasks_failed = tasks_failed + 1 WHERE worker_id = ?`, workerID)
	}
}
