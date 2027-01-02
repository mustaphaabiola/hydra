# Operations & Day-2 Guide

## Multi-Stage Cross-Agent Pipelines

Dispatch a task that moves from implementation to CI to cross-model review and merge:

```json
{
  "title": "Add rate limiter middleware",
  "prompt": "Implement token-bucket rate limiting with unit tests.",
  "base_branch": "main",
  "pipeline": [
    { "kind": "implement", "required_tags": ["codex"] },
    { "kind": "review", "required_tags": ["claude", "reviewer"] },
    { "kind": "merge" }
  ]
}
```

If the reviewer returns `CHANGES_REQUESTED`, Hydra routes the structured file/line feedback back to an implementing worker. If CI fails, Hydra steers the implementer with the failing check summary.

When `pipeline` is omitted, Hydra uses a single-stage default pipeline: `[{"kind": "implement", "required_tags": <required_tags>}]`. A task with the default pipeline stops for review/approval and requires an explicit `approve_and_merge` call to merge.

## Cross-Task DAGs (`dispatch_dag` / `depends_on`)

Dispatch a dependency graph atomically via `dispatch_dag` (MCP) or `POST /api/v1/dags`. Downstream tasks stay queued until every upstream dependency reaches `MERGED` (ensuring their commits are on `base_branch`), cycles are rejected via Kahn's algorithm, and upstream failures/cancellations propagate automatically.

Because the default pipeline is `implement`-only, upstream tasks that downstream tasks depend on must include a `merge` stage (or be merged manually via `approve_and_merge`):

```json
{
  "tasks": [
    {
      "ref": "schema",
      "title": "Add DB schema",
      "prompt": "...",
      "pipeline": [
        { "kind": "implement", "required_tags": ["codex"] },
        { "kind": "merge" }
      ]
    },
    {
      "ref": "api",
      "title": "Build API",
      "prompt": "...",
      "depends_on": ["schema"],
      "pipeline": [
        { "kind": "implement", "required_tags": ["codex"] },
        { "kind": "merge" }
      ]
    },
    {
      "ref": "ui",
      "title": "Build UI",
      "prompt": "...",
      "depends_on": ["schema"],
      "pipeline": [
        { "kind": "implement", "required_tags": ["agy"] },
        { "kind": "merge" }
      ]
    },
    {
      "ref": "e2e",
      "title": "Add E2E tests",
      "prompt": "...",
      "depends_on": ["api", "ui"],
      "required_tags": ["claude"]
    }
  ]
}
```

Single `dispatch_task` calls also accept `depends_on: ["task-..."]`.

## Inspecting Tasks, Logs, Events, and Live Steering

Logs go to files under `~/.local/state/hydra/` rather than stdout:

```bash
hydra logs                 # ~/.local/state/hydra/hub.log
hydra logs worker-<id>     # ~/.local/state/hydra/worker-<id>.log
```

Direct HTTP endpoints:

```bash
# Health check
curl http://100.64.0.10:7337/healthz

# List all tasks
curl -H "Authorization: Bearer $HYDRA_TOKEN" \
  http://100.64.0.10:7337/api/v1/tasks | jq

# Inspect a task's full audit trail (leases, steers, cooldown failovers, reviews)
curl -H "Authorization: Bearer $HYDRA_TOKEN" \
  http://100.64.0.10:7337/api/v1/tasks/<task-id>/events | jq

# Inject a mid-turn steer directly
curl -X POST -H "Authorization: Bearer $HYDRA_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"message":"Also add table-driven edge-case tests"}' \
  http://100.64.0.10:7337/api/v1/tasks/<task-id>/steer
```

## GitHub App Auth & Instant CI Webhooks (Recommended over PAT)

Instead of a static `GITHUB_TOKEN`, mint short-lived scoped installation tokens automatically:

```bash
export GITHUB_APP_ID="123456"
export GITHUB_INSTALLATION_ID="78901234"
export GITHUB_PRIVATE_KEY_PATH="/path/to/app.private-key.pem"
export GITHUB_WEBHOOK_SECRET="webhook-hmac-secret"
```

Point your GitHub App / repo webhook (`check_run` / `check_suite` events) at `https://<hub-host>/webhooks/github` for immediate CI transitions instead of waiting for the 5-second poll loop.

## Keeping Hub & Workers Running in the Background

- **Built-in daemon mode:** `hydra hub` and `hydra worker` detach to the background by default; stop them with `hydra end` (`hydra end hub` / `hydra end worker`).
- **Quick foreground supervision:** run with `--foreground` inside `tmux` sessions on each machine.
- **Linux (`systemd`):** wrap `hydra worker --foreground ...` in a user unit with `Restart=always` and `RestartSec=5`.
- **macOS (`launchd`):** run `hydra worker --foreground ...` as a `LaunchAgent` with `KeepAlive: true`.
- Workers automatically reconnect their outbound WebSocket if the Hub restarts or the network blips; in-flight leases expire after 60s (`--lease-seconds`) and re-queue without losing pushed commits.

## Adding Generic CLI Workers

Any one-shot CLI agent can join the fleet using `--cli generic`:

```bash
hydra worker \
  --worker-id custom-1 \
  --hub http://100.64.0.10:7337 \
  --token "$HYDRA_TOKEN" \
  --cli generic \
  --binary /path/to/my-agent-script \
  --tags custom,docs \
  --repo-url git@github.com:your-org/your-repo.git
```

The script receives the prompt on `stdin` and via `HYDRA_PROMPT` (along with `HYDRA_TASK_ID`, `HYDRA_BRANCH`, `HYDRA_BASE_BRANCH`, and `HYDRA_STAGE`).

## Security & Networking Notes

- **Credential isolation:** Codex, Claude, and `agy` OAuth credentials never leave their host machine.
- **TLS:** If not running over Tailscale/WireGuard, enable TLS on the Hub with `--tls-cert` and `--tls-key`.
- **Zero repo pollution:** Transient leases, heartbeats, and steers live in SQLite (`--db`). Durable cross-agent handoff notes are written to PR comments and the orphan branch `refs/heads/agent-state`, never to `main`.
- **Troubleshooting worker push failures:** Verify `ssh -T git@github.com` (or HTTPS git credentials) works non-interactively on each worker machine, since workers run git with `GIT_TERMINAL_PROMPT=0`.
