package hub

import (
	"context"
	"fmt"
	"time"

	"github.com/mustaphaabiola/hydra/internal/protocol"
	"github.com/mustaphaabiola/hydra/internal/store"
)

// RunScheduler runs deterministic background loops: lease expiry, cooldown recovery, CI polling, and steer retries.
func (s *Server) RunScheduler(ctx context.Context) {
	ticker := time.NewTicker(s.cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.Tick(ctx)
		}
	}
}

// Tick executes one deterministic control-plane sweep (also callable directly in tests).
func (s *Server) Tick(ctx context.Context) {
	now := s.now()

	// 1. Expire stale leases and return tasks to QUEUED (FR-06).
	if expired, err := s.store.ExpireLeases(ctx, now); err == nil && len(expired) > 0 {
		for _, t := range expired {
			s.log.Printf("lease expired for task %s; re-queued preserving branch %s", t.ID, t.Branch)
		}
	}

	// 2. Recover workers whose cooldown period has elapsed (FR-07).
	if n, err := s.store.RecoverCooledDownWorkers(ctx, now); err == nil && n > 0 {
		s.log.Printf("recovered %d workers from cooldown", n)
	}

	// 3. Re-deliver any unacknowledged steer messages over live WS (FR-20).
	s.retryPendingSteers(ctx)

	// 4. Propagate upstream DAG failures/cancellations to blocked downstream tasks.
	if n, err := s.store.PropagateFailedDependencies(ctx); err == nil && n > 0 {
		s.log.Printf("propagated DAG failure to %d downstream task(s)", n)
	}

	// 5. Poll GitHub Actions CI for tasks in CI_PENDING (FR-14, FR-15).
	s.PollCIOnce(ctx)

	// 6. Monitor GitHub Deployment health for recently MERGED tasks.
	s.monitorDeployments(ctx)

	// 7. Reconcile adaptive reviewer assignments and advance durable objectives.
	s.reconcileObjectives(ctx)
}

func (s *Server) retryPendingSteers(ctx context.Context) {
	tasks, err := s.store.ListTasks(ctx)
	if err != nil {
		return
	}
	for _, t := range tasks {
		if t.AssignedWorkerID == "" || t.State.IsTerminal() {
			continue
		}
		steers, err := s.store.GetPendingSteers(ctx, t.ID)
		if err != nil || len(steers) == 0 {
			continue
		}
		for _, sm := range steers {
			if s.pushToWorker(t.AssignedWorkerID, protocol.WSTypeSteer, sm) {
				_ = s.store.MarkSteerDelivered(ctx, sm.ID)
			}
		}
	}
}

// PollCIOnce checks GitHub Actions status for all CI_PENDING tasks (FR-14, FR-15).
func (s *Server) PollCIOnce(ctx context.Context) {
	if s.gh == nil {
		return
	}
	tasks, err := s.store.ListTasks(ctx)
	if err != nil {
		return
	}
	for _, t := range tasks {
		if t.State != protocol.TaskStateCIPending || t.Repo == "" || t.LastCommitSHA == "" {
			continue
		}
		// Reconcile/rediscover PR if initial CreateOrUpdatePR response was lost (e.g. network drop or Hub restart).
		if t.PRNumber == 0 && t.Branch != "" {
			body := fmt.Sprintf("## Hydra Task `%s`\n\n**Commit:** `%s`\n\n### Summary\n%s\n", t.ID, t.LastCommitSHA, t.Summary)
			pr, err := s.gh.CreateOrUpdatePR(ctx, t.Repo, t.Branch, t.BaseBranch, t.Title, body)
			if err != nil {
				s.log.Printf("reconcile PR for task %s: %v", t.ID, err)
				continue
			}
			if pr != nil && pr.Number > 0 {
				t.PRNumber = pr.Number
				t.PRURL = pr.HTMLURL
				_, _ = s.store.UpdateTaskFields(ctx, t.ID, store.TaskUpdate{
					PRNumber: &pr.Number,
					PRURL:    &pr.HTMLURL,
				})
				_ = s.store.AppendEvent(ctx, t.ID, "PR_RECONCILED", "hub", fmt.Sprintf("reconciled PR #%d (%s)", pr.Number, pr.HTMLURL))
			}
		}
		ci, err := s.gh.GetCIStatus(ctx, t.Repo, t.LastCommitSHA)
		if err != nil {
			s.log.Printf("poll CI for task %s: %v", t.ID, err)
			continue
		}
		effectiveState := ci.State
		effectiveSummary := ci.Summary
		hasMandatory := false
		if t.ObjectiveID != "" {
			if obj, oerr := s.store.GetObjective(ctx, t.ObjectiveID); oerr == nil && len(obj.MandatoryChecks) > 0 {
				hasMandatory = true
				effectiveState, effectiveSummary = evaluateMandatoryChecks(ci, t.LastCommitSHA, obj.MandatoryChecks)
			}
		}
		statusStr := effectiveState
		_, _ = s.store.UpdateTaskFields(ctx, t.ID, store.TaskUpdate{CIStatus: &statusStr})

		switch effectiveState {
		case "success", "none":
			if effectiveState == "none" && hasMandatory {
				continue
			}
			// Check for stale base / merge conflicts before advancing (FR-15).
			if t.PRNumber > 0 {
				if pr, err := s.gh.GetPR(ctx, t.Repo, t.PRNumber); err == nil && pr != nil &&
					(pr.MergeableState == "dirty" || (pr.Mergeable != nil && !*pr.Mergeable)) {
					need := true
					_, _ = s.store.UpdateTaskFields(ctx, t.ID, store.TaskUpdate{NeedsRebase: &need})
					_, _ = s.store.EnqueueSteer(ctx, t.ID, "", "hub",
						fmt.Sprintf("PR #%d has merge conflicts with %s. Rebase branch %s onto origin/%s and push.", t.PRNumber, t.BaseBranch, t.Branch, t.BaseBranch))
					_, _ = s.store.TransitionTask(ctx, t.ID, protocol.TaskStateQueued, "hub", "merge conflict; routing rebase")
					continue
				}
			}
			if _, err := s.advanceAfterCI(ctx, &t, "ci-gate"); err != nil {
				s.log.Printf("advanceAfterCI for %s: %v", t.ID, err)
			}
		case "failure":
			attempts := t.CIFixAttempts + 1
			_, _ = s.store.UpdateTaskFields(ctx, t.ID, store.TaskUpdate{CIFixAttempts: &attempts})
			msg := fmt.Sprintf("CI failed on commit %s (attempt %d/%d): %s\nPlease fix the failing checks and push a new commit.", t.LastCommitSHA, attempts, t.MaxCIFixAttempts, effectiveSummary)
			_ = s.store.AppendTranscript(ctx, t.ID, "ci-gate", "steer", msg)
			if t.MaxCIFixAttempts > 0 && attempts >= t.MaxCIFixAttempts {
				esc := fmt.Sprintf("CI fix attempt limit reached (%d/%d): %s", attempts, t.MaxCIFixAttempts, effectiveSummary)
				_, _ = s.store.TransitionTask(ctx, t.ID, protocol.TaskStateNeedsInput, "ci-gate", esc)
				s.fireWorkflowEvent(ctx, "NEEDS_INPUT", map[string]string{"task_id": t.ID, "question": esc})
				s.notifySSE("needs_input")
				continue
			}
			// Automatically steer implementing worker with failing check details (FR-14).
			_, _ = s.store.EnqueueSteer(ctx, t.ID, "", "ci-gate", msg)
			_, _ = s.store.TransitionTask(ctx, t.ID, protocol.TaskStateQueued, "ci-gate", "CI failed; routed fix turn")
		}
	}
}
