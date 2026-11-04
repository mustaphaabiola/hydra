package store

import (
	"context"
	"errors"
	"github.com/mustaphaabiola/hydra/internal/protocol"
	"strconv"
	"strings"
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
