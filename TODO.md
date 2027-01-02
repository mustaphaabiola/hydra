# Hydra TODO

Remaining hardening and live multi-machine acceptance work.

## Completed in Automated Suite

- [x] **Crash / idempotency failure testing (Horde-style)** (`e2e/chaos_test.go` `TestHordeStyleLostPRResponseRestartAndExactOnceMerge`, `internal/hub/scheduler.go` `PollCIOnce`)
  - Reconciles/rediscovers existing PRs after lost GitHub responses and Hub daemon restart without creating duplicates, verifies CI checks, merges exact-once, and observes deployment transitions (`none` -> `pending` -> `success`).
- [x] **Codex protocol-level steer acknowledgement** (`internal/driver/driver.go` `SteerAckDriver`, `internal/driver/codex.go`, `internal/worker/listener.go`)
  - Codex ACKs steers/peer messages synchronously on `turn/steer` RPC response; Claude/Agy defer ACK until `SignalSubmitted` or `SignalNeedsInput`.
- [x] **Automated 3-provider, 10-task DAG chaos test** (`e2e/chaos_test.go` `TestChaosMultiProviderDAGFailuresAndRecovery`)
  - Covers `target_files` pre-execution lock blocking, failed checkpoint push held in `NEEDS_INPUT` across lease expiry, disconnected worker lease failover, quota cooldown fallback, and post-hoc file collision detection.

## Remaining Hardening

- [ ] **Mid-turn message correlation for Claude & Agy** (`internal/driver/claude.go`, `internal/driver/agy.go`)
  - Claude and Agy CLIs do not currently return per-steer RPC IDs, so ACKs wait for turn end / `NEEDS_INPUT`. Wire protocol-level correlation if/when those CLIs expose message/turn IDs.
- [ ] **Undeclared parallel file edits** (`internal/store/sqlite.go`, `internal/store/v3.go`)
  - Tasks without `target_files` are caught post-hoc by `DetectFileCollisions`. Decide whether to require/infer `target_files` on parallel dispatches or auto-pause colliding tasks.
- [ ] **Provider-billed spend & mid-turn model switching** (`internal/driver/codex.go`, `internal/driver/agy.go`, `internal/worker/listener.go`)
  - Codex/Agy fall back to env-configurable `EstimateTokenCostUSD` when billing is absent; `liveModel` applies on next task start.
- [ ] **Structured cooldown detection** (`internal/driver/signals.go`)
  - Prefer structured provider error codes over stderr regex matching wherever CLIs emit JSON errors.

## Live Multi-Machine Soak Test

- [ ] **20-issue overnight fleet soak test** (against `mustaphaabiola/testfail` or staging repo)
  - 3 live machines over Tailscale, 3 real providers (`codex`, `claude`, `agy`), 20 GitHub issues overnight.
  - Survive 2 disconnected machines and 1 exhausted subscription; measure correctly merged PRs per hour of human intervention.
