package hub

import (
	"context"
	"github.com/mustaphaabiola/hydra/internal/protocol"
	"time"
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
	now := time.Now().UTC()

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

	// 6. Monitor GitHub Deployment health for recently MERGED tasks.
	s.monitorDeployments(ctx)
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
