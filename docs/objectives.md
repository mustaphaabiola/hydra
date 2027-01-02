# Durable Objectives Operator Guide

Durable objectives let you hand Hydra a goal once, receive an `objective_id`, and close your interactive Codex, Claude Code, or Antigravity session. The Hydra Hub owns the objective state machine in SQLite and keeps advancing it whenever eligible worker capacity is available.

## Quickstart (One Machine, One Codex Worker)

Start the Hub and local worker in the background (detached from your interactive terminal):

```bash
hydra hub --cli codex
```

Preview the resolved topology, review fallback, mandatory checks, and release policy before dispatching (read-only; nothing persisted):

```bash
hydra objective start \
  --repo OWNER/REPO \
  --base main \
  --goal "Stabilise this repository without removing features" \
  --profile stabilise \
  --brief ./Stabilise-Brief.md \
  --review adaptive \
  --auto-merge \
  --mandatory-check unit-tests \
  --mandatory-check lint \
  --dry-run
```

Submit the durable objective:

```bash
hydra objective start \
  --repo OWNER/REPO \
  --base main \
  --goal "Stabilise this repository without removing features" \
  --profile stabilise \
  --brief ./Stabilise-Brief.md \
  --review adaptive \
  --auto-merge \
  --request-key stabilise-2027-01
```

Hydra commits the objective and the contents + SHA-256 digest of `--brief` to SQLite before printing the `objective_id`. You can now close your terminal or AI coding session; remote workers never need access to the local brief file.

## Detach, Inspect, Steer, Pause, Resume, Cancel

From any later terminal or coding session:

```bash
# List all durable objectives
hydra objective list

# Inspect state, phase, revision, findings, audits, child tasks, and wait reason
hydra objective status obj-xxxxxxxx

# Stream durable event history
hydra objective events obj-xxxxxxxx --follow

# Pause, steer, resume, or cancel
hydra objective pause  obj-xxxxxxxx --reason "Waiting for release window"
hydra objective steer  obj-xxxxxxxx --message "Prioritise auth and session leaks first"
hydra objective resume obj-xxxxxxxx
hydra objective cancel obj-xxxxxxxx --reason "Superseded"
```

## MCP Usage (Close Your Session Immediately After Ack)

From Codex, Claude Code, or Antigravity with `hydra mcp` configured:

- `create_objective`: accepts `goal`, `profile` (`general` | `stabilise`), `repo`, `base_branch`, `brief_path` (or `brief_content`), `review_policy`, `auto_merge`, `mandatory_checks`, `deployment_policy`, `budget`, `request_key`, and `dry_run`.
- `list_objectives`, `get_objective_status`, `get_objective_events`
- `pause_objective`, `resume_objective`, `steer_objective`, `cancel_objective`

Once `create_objective` returns an `objective_id`, you can close your interactive session immediately. The Hub scheduler (`hydra hub`) drives every subsequent phase without an active MCP connection.

## Runtime Reviewer Selection (`--review`)

| Policy | Behavior |
| --- | --- |
| `adaptive` (default) | 1) Different eligible worker (`distinct_worker`, preferring another provider when available). 2) If another worker is registered but busy, waits up to `--review-wait` seconds. 3) If no second worker is registered, falls back immediately on the single worker: `native_subagent` (fresh read-only child thread if supported) or `fresh_thread` (sequential fresh read-only thread after implementation ends). 4) Otherwise `waiting_for_reviewer`. |
| `distinct_worker` | Strict. Requires a different worker ID; never relaxes to solo review. |
| `distinct_provider` | Strict. Requires a different provider CLI; never relaxes. |
| `human_approval` | Strict. Waits for human approval; never relaxes. |

Every review and audit runs in an isolated read-only checkout of the pinned SHA, excludes the implementer's transcript and unrelated `.vibe/` notes, and prevents commits/pushes/merges/deployments even on crash or cooldown paths. Same-provider reviews are never labelled `cross_provider`.

## Stabilisation Profile (`--profile stabilise`)

1. **Pin base & read-only full audit:** Pins remote `base_branch` SHA and runs a read-only `audit` stage over the full tree (no branch, commit, or PR).
2. **Reconcile findings:** Tracks stable finding IDs (`confirmed`, `uncertain`, `resolved`, `rejected`, `newly_discovered`, `regressed`) across all severities.
3. **Bounded fixes:** Dispatches reversible fixes in isolated branches with declared `target_files` reservations (sequential with 1 worker; parallel only when capacity and file ownership allow).
4. **Fresh mandatory CI checks:** Verifies every configured `--mandatory-check` by name on the exact candidate SHA. Missing, skipped, neutral, stale, or cancelled mandatory checks cannot authorise a merge.
5. **Isolated review & serialised merge:** Merges at most one qualifying PR at a time per `repo@base` when `--auto-merge` is explicitly enabled (default is `pr_only`). Invalidates stale approvals on new commits or base branch movement.
6. **Post-merge & deployment verification:** Confirms merge SHA, post-merge checks, and optional Cloudflare Worker + environment + SHA + read-only `--smoke-url` checks. On failure, suspends unrelated releases and dispatches a priority recovery task.
7. **Two clean full audits:** Completes only when zero confirmed critical/high defects and zero introduced regressions remain, all required checks and deployments are verified, and **two separate complete clean audits** on the **same unchanged SHA** find no material issues.

## Surviving Process & Reboot Supervision

The submitting terminal or MCP session does **not** need to stay open, but two processes must remain alive for work to progress:

1. `hydra hub` (holds SQLite + scheduler + GitHub/CI/deployment polling)
2. At least one eligible `hydra worker` (embedded in `hydra hub` unless `--no-worker` is passed, or running separately via `hydra worker`)

### Linux (`systemd --user`)

Create `~/.config/systemd/user/hydra-hub.service`:

```ini
[Unit]
Description=Hydra Control Plane & Local Worker
After=network-online.target

[Service]
Type=simple
ExecStart=%h/.local/bin/hydra hub --foreground --cli codex
Restart=always
RestartSec=5
Environment=GITHUB_TOKEN=github_pat_...

[Install]
WantedBy=default.target
```

Enable lingering so it survives logout and machine reboots:

```bash
systemctl --user daemon-reload
systemctl --user enable --now hydra-hub.service
loginctl enable-linger "$USER"
```

### macOS (`launchd`)

Create `~/Library/LaunchAgents/io.hydra.hub.plist` with `KeepAlive: true` and `RunAtLoad: true` invoking `hydra hub --foreground --cli codex`, then load with `launchctl load -w ~/Library/LaunchAgents/io.hydra.hub.plist`.

## Disposable-Repository Smoke Test (Real Codex Worker)

To verify a real installed `codex` CLI against a disposable local bare Git repository (never against a live repo):

```bash
./scripts/smoke-codex-objective.sh
```

## Remaining Limitations

- **Single-account context separation:** On a single Codex worker, `native_subagent` and `fresh_thread` provide isolated read-only context separation, not independent multi-provider review. Use `--review distinct_provider` when cross-provider independence is mandatory.
- **Native subagent discovery:** Currently implemented for Codex (`codex app-server --stdio`); Claude and `agy` workers automatically use `fresh_thread` in solo adaptive mode.
- **Cloudflare verification:** Without a custom `DeploymentVerifier` plugin, Cloudflare verification requires GitHub Deployment metadata matching the Worker/environment/SHA plus configured read-only `--smoke-url` endpoints.
- **Live GitHub branch protections / merge queues:** Enforced by GitHub's API on merge; Hydra respects errors and revalidates if the base advances.
