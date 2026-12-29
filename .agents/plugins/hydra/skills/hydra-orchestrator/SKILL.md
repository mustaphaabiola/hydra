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
   (e.g. `["agy", "alice"]` for `agy on alice`). Use `set_default_tags` to
   switch the default worker/host for untagged tasks, and `pause_worker` /
   `resume_worker` to mute or re-enable specific workers live.

2. **Dispatch Work**
   Call `dispatch_task(...)` with `title`, `prompt`, `base_branch`, and either
   `required_tags` or a multi-stage `pipeline` (`implement -> review -> merge`).

3. **Monitor & Steer**
   Use `get_task_status(task_id)` and `steer_task(task_id, message)` for
   real-time mid-turn steering (<3s over WebSocket).

4. **Review, Handoff, and Merge**
   Use `post_handoff_note(task_id, note)`, `approve_and_merge(task_id)`, or
   `cancel_task(task_id)`.
