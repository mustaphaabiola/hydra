---
name: hydra-orchestrator
description: >-
  Orchestrate a distributed fleet of remote Codex, Claude Code, and Antigravity
  agent workers across separate machines via the Hydra Control Plane and GitHub.
license: Apache-2.0
compatibility: Codex CLI, Claude Code, Antigravity CLI (agy)
metadata:
  version: "1.0.0"
  category: orchestration
allowed-tools: list_workers get_config set_repo set_default_tags pause_worker resume_worker list_tasks dispatch_task dispatch_dag get_task_status steer_task cancel_task approve_and_merge post_handoff_note
---

# Hydra Distributed Multi-Agent Orchestrator

Use the Hydra MCP tools to dispatch, monitor, steer, review, and merge coding
tasks across your distributed fleet of remote worker machines.

## Core Workflow

1. **Inspect & Control Fleet Capacity**
   Call `list_workers()` first to see which remote workers are `ONLINE`,
   `BUSY`, `PAUSED`, or in `COOLDOWN`, along with their hostnames and tags
   (every worker is automatically tagged with its CLI and short hostname, e.g.
   `["agy", "alice"]` for `agy on alice` or `["codex", "bob"]` for `codex on bob`).
   - Use `set_default_tags(default_tags: ["agy", "alice"])` to dynamically switch
     which worker/host handles untagged tasks (pass `[]` to clear).
   - Use `pause_worker(worker_id)` / `resume_worker(worker_id)` to mute or
     re-enable a specific worker without restarting it.

2. **Dispatch Work (Single-Stage or Multi-Stage Pipeline)**
   Call `dispatch_task(...)` with a clear `title`, detailed `prompt`,
   `base_branch` (default `main`), and either `required_tags` or a multi-stage
   `pipeline`:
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
   Each task runs on an isolated branch (`agent/<worker-id>/<task-id>`).
   Parallel tasks never collide on local files.

3. **Monitor & Steer in Real Time**
   - Poll `get_task_status(task_id)` to track state transitions:
     `QUEUED -> LEASED -> RUNNING -> CI_PENDING -> REVIEW -> ADDRESSING_FEEDBACK -> APPROVED -> MERGED`
     (plus `NEEDS_INPUT`, `FAILED`, `CANCELLED`).
   - If a worker is in `RUNNING` or `NEEDS_INPUT` and needs course correction,
     call `steer_task(task_id, message)` to inject mid-turn feedback over
     WebSocket in under 3 seconds.
   - If a worker hits an OAuth rate limit (`COOLDOWN`), Hydra automatically
     re-queues the task and another eligible worker resumes from the last
     pushed commit on the task's GitHub branch.

4. **Review, Handoff, and Merge**
   - Use `post_handoff_note(task_id, note)` to persist cross-agent context on
     the PR and orphan `agent-state` branch without polluting `main`.
   - Call `approve_and_merge(task_id)` once CI is green and review is approved
     (if not already configured with an automatic `merge` pipeline stage).
   - Call `cancel_task(task_id)` to interrupt an active worker and release its
     lease.
