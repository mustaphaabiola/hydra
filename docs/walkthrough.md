# Walkthrough: 2 Machines Running Separate Codex Accounts

Assume **alice** (e.g. Tailscale IP `100.64.0.10`) runs the Hub, Alice's Codex worker, and your interactive session, and **bob** runs Bob's Codex worker (connecting outbound; no inbound ports needed on `bob`).

## 1. Build and copy the binary to both machines

```bash
# On alice (build ./bin/hydra and put it on PATH):
make build
cp ./bin/hydra ~/.local/bin/hydra

# If bob is Linux x86_64, cross-compile and copy:
GOOS=linux GOARCH=amd64 go build -o bin/hydra-linux-amd64 ./cmd/hydra
scp bin/hydra-linux-amd64 user@bob:~/hydra
# (If bob is the same OS/arch, just `scp ./bin/hydra user@bob:~/hydra`.)
```

## 2. Start the Hub on `alice`

Use a fine-grained GitHub PAT with `Contents: R/W`, `Pull requests: R/W`, and `Checks: Read` on your target repo:

```bash
export HYDRA_TOKEN="pick-a-long-random-secret"
export GITHUB_TOKEN="github_pat_..."

hydra hub \
  --addr 100.64.0.10:7337 \
  --db ~/hydra.db \
  --repo your-org/your-repo
```

*(Replace `100.64.0.10` with `alice`'s Tailscale or LAN IP, or `0.0.0.0:7337` to bind all interfaces. Pass `--no-worker` if you want to start workers explicitly as shown below.)*

## 3. Start Codex Worker on `alice`

Ensure `codex` is logged in locally with the `apollo` account and `git` can push to the repo:

```bash
hydra worker \
  --worker-id alice-codex \
  --hub http://100.64.0.10:7337 \
  --token "pick-a-long-random-secret" \
  --cli codex \
  --tags codex,alice,apollo \
  --repo-url git@github.com:your-org/your-repo.git \
  --workdir ~/hydra-workspaces
```

## 4. Start Codex Worker on `bob`

Log into `codex` with the `athena` account on `bob`, ensure `git` can push to the repo, and run:

```bash
./hydra worker \
  --worker-id bob-codex \
  --hub http://100.64.0.10:7337 \
  --token "pick-a-long-random-secret" \
  --cli codex \
  --tags codex,bob,athena \
  --repo-url git@github.com:your-org/your-repo.git \
  --workdir ~/hydra-workspaces
```

## 5. Verify both workers are online

```bash
curl -H "Authorization: Bearer pick-a-long-random-secret" \
  http://100.64.0.10:7337/api/v1/workers | jq
```

Both `alice-codex` and `bob-codex` should show `"status": "ONLINE"`.

## 6. Connect your interactive session (MCP)

Export these in the shell where you launch `agy`, `claude`, or `codex` (or skip if `hub.json` already exists on `alice`):

```bash
export HYDRA_HUB_URL="http://100.64.0.10:7337"
export HYDRA_TOKEN="pick-a-long-random-secret"
```

Load the plugin (`.agents/plugins/hydra/` for `agy`, `.claude-plugin/plugin.json` or `claude mcp add` for Claude Code, `codex mcp add` for Codex) and ask your interactive agent to list workers and dispatch parallel Codex tasks.

---

## Multi-CLI Worker Flag Examples

**Codex worker (`alice`, account `apollo`):**
```bash
./bin/hydra worker \
  --worker-id alice-codex \
  --hub http://100.64.0.10:7337 \
  --token "$HYDRA_TOKEN" \
  --cli codex \
  --tags codex,alice,apollo \
  --repo-url git@github.com:owner/repo.git
```

**Claude Code reviewer (`bob`, account `athena`):**
```bash
./bin/hydra worker \
  --worker-id bob-claude \
  --hub http://100.64.0.10:7337 \
  --token "$HYDRA_TOKEN" \
  --cli claude \
  --tags claude,bob,athena,reviewer \
  --repo-url git@github.com:owner/repo.git
```

**Antigravity (`agy`) worker (`carol`, account `hermes`):**
```bash
./bin/hydra worker \
  --worker-id carol-agy \
  --hub http://100.64.0.10:7337 \
  --token "$HYDRA_TOKEN" \
  --cli agy \
  --tags agy,carol,hermes,frontend \
  --repo-url git@github.com:owner/repo.git
```
