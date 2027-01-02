# Hydra

Run Codex, Claude Code, and `agy` on your own machines, directed from a single agent session. Each machine keeps its own login. With GitHub connected, merges are gated on CI.

```text
Interactive Agent (agy / Claude Code / Codex)
  |  MCP stdio
  v
hydra mcp --HTTP--> hydra hub (SQLite + Scheduler + CI/PR Gate) <--API/Webhooks--> GitHub
                       ^                                                              ^
                       | outbound WS/HTTP                                    git push |
                       +---- hydra worker (alice: local Codex login) -----------------+
                       +---- hydra worker (bob: local Claude login) ------------------+
                       +---- hydra worker (carol: local agy login) -------------------+
```

## Quickstart (No Config File Needed)

Requires [Nix](https://nixos.org/download/) (works on Linux and macOS, not just NixOS), or use the prebuilt binary below. One command for the hub, two per remote machine.

### 1. Connect GitHub (required for PRs & CI-gated merges)

Skip this step if you only want to test scratch prompts without a repo. Otherwise:

- **Hub machine:** export a fine-grained GitHub PAT with `Contents: R/W`, `Pull requests: R/W`, and `Checks: Read` (or configure a GitHub App; see [Operations](docs/operations.md#github-app-auth--instant-ci-webhooks-recommended-over-pat)):
  ```bash
  export GITHUB_TOKEN="github_pat_..."
  ```
- **Every worker machine:** ensure non-interactive `git push` works (e.g. `ssh -T git@github.com` or an HTTPS credential helper). Workers push task branches directly to GitHub with `GIT_TERMINAL_PROMPT=0`.

### 2. Start the Hub (`alice`)

Starts the Control Plane in the background **and** auto-starts local worker(s) for every detected CLI on `PATH` (`codex`, `claude`, `agy`). Prints the dashboard URL and a `hydra join <code>` command, and writes `~/.local/state/hydra/hub.json`:

```bash
nix run github:mustaphaabiola/hydra -- hub
```

*(Pass `--foreground` to stay attached, or `--no-worker` for a hub-only node. Stop anytime with `hydra end`.)*

### 3. Pair and Start Remote Workers (`bob`, optional)

`join` only saves the hub URL and token to `~/.local/state/hydra/hub.json`; `worker` reads it and starts outbound background worker(s) for every detected CLI (zero inbound ports needed on the remote machine):

```bash
nix run github:mustaphaabiola/hydra -- join <code-printed-by-hub>
nix run github:mustaphaabiola/hydra -- worker
```

*(Pass `--cli codex`, `--cli claude`, `--cli agy`, or `--cli codex,claude` to pin specific CLIs instead of auto-detecting.)*

### 4. Connect MCP to Your Interactive Session

Put `hydra` on `PATH` (`nix profile install github:mustaphaabiola/hydra` or the install script below). `hydra mcp` reads `~/.local/state/hydra/hub.json` automatically:

- **Antigravity (`agy`):** auto-discovered inside a clone of this repo via `.agents/plugins/hydra/`, or install globally from a clone:
  ```bash
  mkdir -p ~/.gemini/config/plugins && cp -r .agents/plugins/hydra ~/.gemini/config/plugins/hydra
  ```
- **Codex CLI:**
  ```bash
  codex mcp add hydra -- hydra mcp
  ```
- **Claude Code:**
  ```bash
  claude mcp add hydra -- hydra mcp
  ```

Ask your session to list workers and dispatch a test task. Tasks without a configured repo run in a scratch directory and return their output in `summary`; when you are ready to work on a repository, tell your agent:

- `"set repo to owner/my-app"` (`set_repo`)
- `"use agy on alice by default"` (`set_default_tags`)
- `"pause codex on alice"` (`pause_worker` / `resume_worker`)

### Other Install Options

**Prebuilt static binary (macOS & Linux, arm64/amd64):**
```bash
curl -fsSL https://raw.githubusercontent.com/mustaphaabiola/hydra/main/install.sh | sh
```

**Docker (Hub):**
```bash
docker build -t hydra .
docker run -d --name hydra-hub -p 7337:7337 -v hydra-data:/data \
  -e HYDRA_TOKEN="your-shared-secret" \
  -e GITHUB_TOKEN="github_pat_..." \
  hydra
```

**CLI subcommands:** `hydra` is a single static Go binary with 8 subcommands: `hub`, `worker`, `join`, `mcp`, `objective`, `logs`, `end` (alias `stop`), and `version`. Optional `.env` overrides load in precedence order: `CLI flags > shell env > ./.env > ~/.hydra.env > ~/.config/hydra/.env` (see [.env.example](.env.example)).

## Docs

- [Durable Objectives Guide](docs/objectives.md): submit long-running Hub-owned goals (`hydra objective start`), adaptive solo/multi-worker review, stabilisation profile, MCP detached workflows, and reboot supervision.
- [2-Machine Walkthrough & Manual Flags](docs/walkthrough.md): build from source, run two machines with separate accounts, and pass explicit worker flags.
- [Operations & Day-2 Guide](docs/operations.md): cross-model pipelines, task DAGs, HTTP API steering, GitHub App webhooks, systemd/launchd, generic CLI workers, and networking.
- [Edge Cases & Gotchas](docs/gotchas.md): port rotation, Tailscale IP detection, non-interactive git auth, local-only mode, OAuth `COOLDOWN` failover, and Nix `vendorHash`.

## Running Tests

```bash
make test
```

Covers SQLite leasing/cooldowns/steering, GitHub App JWT and REST API, Hub state machine and CI gating, all 4 agent CLI drivers (`codex`, `claude`, `agy`, `generic`), Git branch failover, and end-to-end acceptance and chaos/recovery tests.

## License

Licensed under the [Apache License, Version 2.0](LICENSE). See [NOTICE](NOTICE) for attribution notices.
