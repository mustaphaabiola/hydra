package store

import (
	"context"
	"errors"
	"github.com/mustaphaabiola/hydra/internal/protocol"
	"strconv"
	"strings"
	"time"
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
