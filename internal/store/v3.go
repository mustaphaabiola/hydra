package store

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/mustaphaabiola/hydra/internal/protocol"
)

// --- Priority 1: Checkpoints & Bounded Auto-Retry ---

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

// --- Priority 7: Token Consumption, Worker Outcomes & Intelligent Routing ---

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

// RecommendWorkers scores eligible workers using subscription capacity, token/spend headroom, cooldown history, and policy.
func (s *Store) RecommendWorkers(ctx context.Context, req protocol.RoutingRecommendRequest) ([]protocol.RoutingRecommendation, error) {
	workers, err := s.ListWorkers(ctx)
	if err != nil {
		return nil, err
	}
	rc, _ := s.GetRuntimeConfig(ctx)
	policy := strings.ToLower(strings.TrimSpace(req.Policy))
	if policy == "" {
		policy = strings.ToLower(strings.TrimSpace(rc.RoutingPolicy))
	}
	if policy == "" {
		policy = "balanced"
	}

	now := time.Now().UTC()
	recs := make([]protocol.RoutingRecommendation, 0, len(workers))
	for _, w := range workers {
		if w.Status == protocol.WorkerStatusOffline || w.Status == protocol.WorkerStatusPaused {
			continue
		}
		if w.Status == protocol.WorkerStatusCooldown && w.CooldownUntil != nil && w.CooldownUntil.After(now) {
			continue
		}
		if w.MaxSpendUSD > 0 && w.SpentUSD >= w.MaxSpendUSD {
			continue
		}
		if w.MaxTokens > 0 && (w.InputTokens+w.OutputTokens) >= w.MaxTokens {
			continue
		}
		workerCaps := append(append([]string{}, w.Tags...), w.SupportedCLIs...)
		if w.ID != "" {
			workerCaps = append(workerCaps, w.ID)
		}
		if sh := shortHost(w.Hostname); sh != "" {
			workerCaps = append(workerCaps, sh)
		}
		if !hasAllTags(workerCaps, req.RequiredTags) {
			continue
		}

		score := 100.0
		reasons := []string{}

		if w.Status == protocol.WorkerStatusOnline {
			score += 25
			reasons = append(reasons, "idle")
		} else if w.Status == protocol.WorkerStatusBusy {
			score -= 30
			reasons = append(reasons, "busy")
		}

		var remSpend float64
		if w.MaxSpendUSD > 0 {
			remSpend = w.MaxSpendUSD - w.SpentUSD
			ratio := remSpend / w.MaxSpendUSD
			weight := 20.0
			if policy == "cheapest" || policy == "highest_capacity" {
				weight = 35.0
			}
			score += ratio * weight
			reasons = append(reasons, fmt.Sprintf("$%.2f budget left", remSpend))
		}

		var remTokens int64
		if w.MaxTokens > 0 {
			remTokens = w.MaxTokens - (w.InputTokens + w.OutputTokens)
			ratio := float64(remTokens) / float64(w.MaxTokens)
			weight := 20.0
			if policy == "highest_capacity" {
				weight = 40.0
			}
			score += ratio * weight
			reasons = append(reasons, fmt.Sprintf("%d tokens left", remTokens))
		}

		// Penalize workers that have frequently hit cooldowns or failures.
		if w.CooldownCount > 0 {
			score -= float64(w.CooldownCount) * 8.0
			reasons = append(reasons, fmt.Sprintf("%d cooldowns", w.CooldownCount))
		}
		totalRuns := w.TasksCompleted + w.TasksFailed
		if totalRuns > 0 {
			successRate := float64(w.TasksCompleted) / float64(totalRuns)
			score += (successRate - 0.5) * 20.0
		}

		// Subscription tier boost for high-complexity tasks or highest_capacity policy.
		tierLow := strings.ToLower(w.SubscriptionTier)
		if (strings.EqualFold(req.Complexity, "high") || policy == "highest_capacity") &&
			(strings.Contains(tierLow, "max") || strings.Contains(tierLow, "pro") || strings.Contains(tierLow, "ultra") || strings.Contains(tierLow, "enterprise")) {
			score += 15
			reasons = append(reasons, "tier:"+w.SubscriptionTier)
		}
		if policy == "cheapest" && (strings.Contains(strings.ToLower(w.Model), "mini") || strings.Contains(strings.ToLower(w.Model), "flash") || strings.Contains(strings.ToLower(w.Model), "haiku")) {
			score += 15
			reasons = append(reasons, "low-cost-model")
		}

		recs = append(recs, protocol.RoutingRecommendation{
			WorkerID:          w.ID,
			Score:             score,
			Reason:            strings.Join(reasons, ", "),
			Status:            w.Status,
			Model:             w.Model,
			SubscriptionTier:  w.SubscriptionTier,
			Tags:              w.Tags,
			RemainingSpendUSD: remSpend,
			RemainingTokens:   remTokens,
		})
	}

	sort.Slice(recs, func(i, j int) bool {
		if recs[i].Score == recs[j].Score {
			return recs[i].WorkerID < recs[j].WorkerID
		}
		return recs[i].Score > recs[j].Score
	})
	return recs, nil
}

// --- Priority 5: Active File Collision Detection (Orbit-style) ---

// DetectFileCollisions scans active file reservations and modified files of all in-flight tasks
// to detect overlapping edits or reservation violations.
func (s *Store) DetectFileCollisions(ctx context.Context) ([]protocol.FileCollision, error) {
	reservations, err := s.ListFileReservations(ctx)
	if err != nil {
		return nil, err
	}
	tasks, err := s.ListTasks(ctx)
	if err != nil {
		return nil, err
	}

	var active []protocol.Task
	for _, t := range tasks {
		if !t.State.IsTerminal() && len(t.ChangedFiles) > 0 {
			active = append(active, t)
		}
	}

	collisions := []protocol.FileCollision{}
	seen := make(map[string]bool)
	addCollision := func(c protocol.FileCollision) {
		a, b := c.TaskA, c.TaskB
		if a > b {
			a, b = b, a
		}
		k := c.Kind + "|" + c.Path + "|" + a + "|" + b
		if seen[k] {
			return
		}
		seen[k] = true
		collisions = append(collisions, c)
	}

	// 1. Check modified files of active tasks against another task's file reservations.
	for _, t := range active {
		for _, f := range t.ChangedFiles {
			nf := normalizeResPath(f)
			if nf == "" {
				continue
			}
			for _, r := range reservations {
				if r.TaskID != t.ID && pathsOverlap(nf, r.Path) {
					addCollision(protocol.FileCollision{
						Path:    nf,
						Kind:    "reservation_overlap",
						TaskA:   t.ID,
						WorkerA: t.AssignedWorkerID,
						TaskB:   r.TaskID,
						WorkerB: r.WorkerID,
						Detail:  fmt.Sprintf("task %s modified %q which overlaps reservation %q held by task %s (%s)", t.ID, nf, r.Path, r.TaskID, r.WorkerID),
					})
				}
			}
		}
	}

	// 2. Check overlapping modified files across pairs of active tasks targeting the same repo & base branch.
	for i := 0; i < len(active); i++ {
		for j := i + 1; j < len(active); j++ {
			ti, tj := active[i], active[j]
			if ti.Repo != tj.Repo || ti.BaseBranch != tj.BaseBranch {
				continue
			}
			for _, fi := range ti.ChangedFiles {
				nfi := normalizeResPath(fi)
				if nfi == "" {
					continue
				}
				for _, fj := range tj.ChangedFiles {
					nfj := normalizeResPath(fj)
					if nfj != "" && pathsOverlap(nfi, nfj) {
						addCollision(protocol.FileCollision{
							Path:    nfi,
							Kind:    "concurrent_edit",
							TaskA:   ti.ID,
							WorkerA: ti.AssignedWorkerID,
							TaskB:   tj.ID,
							WorkerB: tj.AssignedWorkerID,
							Detail:  fmt.Sprintf("tasks %s and %s both modified %q on %s (%s)", ti.ID, tj.ID, nfi, ti.Repo, ti.BaseBranch),
						})
					}
				}
			}
		}
	}

	return collisions, nil
}
