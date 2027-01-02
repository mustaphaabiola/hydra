#!/usr/bin/env bash
set -euo pipefail

# Reproducible disposable-repository smoke test for ONE real installed Codex worker.
# Creates a temporary bare Git repo, starts an isolated Hydra Hub + Codex worker on a
# temporary SQLite DB, submits a durable objective, detaches, and polls status.
# Never touches any live repository or running Hub instance.

if ! command -v codex >/dev/null 2>&1; then
  echo "error: 'codex' CLI not found on PATH. Install Codex CLI and sign in first." >&2
  exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
HYDRA_BIN="${HYDRA_BIN:-${REPO_ROOT}/bin/hydra}"

if [[ ! -x "${HYDRA_BIN}" ]]; then
  echo "Building hydra binary..."
  (cd "${REPO_ROOT}" && go build -o "${HYDRA_BIN}" ./cmd/hydra)
fi

TMP_ROOT="$(mktemp -d "${TMPDIR:-/tmp}/hydra-codex-smoke.XXXXXX")"
HUB_PID=""
cleanup() {
  if [[ -n "${HUB_PID}" ]]; then
    kill "${HUB_PID}" 2>/dev/null || true
    wait "${HUB_PID}" 2>/dev/null || true
  fi
  echo "Disposable smoke workspace preserved at: ${TMP_ROOT}"
}
trap cleanup EXIT

BARE_REPO="${TMP_ROOT}/origin.git"
SEED_DIR="${TMP_ROOT}/seed"
DB_PATH="${TMP_ROOT}/hydra.db"
WORK_DIR="${TMP_ROOT}/workspaces"
LOG_FILE="${TMP_ROOT}/hub.log"
TOKEN="smoke-token-$(date +%s)"
PORT=$((18000 + RANDOM % 1000))
HUB_URL="http://127.0.0.1:${PORT}"

echo "1. Creating disposable bare Git repository at ${BARE_REPO}..."
git init --bare -b main "${BARE_REPO}" >/dev/null
git clone "${BARE_REPO}" "${SEED_DIR}" >/dev/null 2>&1
git -C "${SEED_DIR}" config user.name "hydra-smoke"
git -C "${SEED_DIR}" config user.email "smoke@hydra.local"
cat > "${SEED_DIR}/README.md" <<'EOF'
# Disposable Smoke Repo

This repository is used only for verifying a single real Codex worker with Hydra durable objectives.
EOF
git -C "${SEED_DIR}" add README.md
git -C "${SEED_DIR}" commit -m "initial commit" >/dev/null
git -C "${SEED_DIR}" push -u origin main >/dev/null 2>&1

echo "2. Starting isolated Hydra Hub + single Codex worker on ${HUB_URL}..."
"${HYDRA_BIN}" hub \
  --foreground \
  --addr "127.0.0.1:${PORT}" \
  --db "${DB_PATH}" \
  --token "${TOKEN}" \
  --cli codex \
  --repo-url "${BARE_REPO}" \
  --workdir "${WORK_DIR}" \
  --poll-seconds 2 \
  --log-file "${LOG_FILE}" &
HUB_PID=$!

for _ in $(seq 1 30); do
  if curl -fsS "${HUB_URL}/healthz" >/dev/null 2>&1; then
    break
  fi
  sleep 0.5
done

echo "3. Running dry-run preview..."
"${HYDRA_BIN}" objective start \
  --hub "${HUB_URL}" \
  --token "${TOKEN}" \
  --repo "local/smoke" \
  --repo-url "${BARE_REPO}" \
  --base main \
  --goal "Audit this disposable repository and report no material issues if README.md is clean" \
  --profile stabilise \
  --review adaptive \
  --dry-run

echo "4. Submitting durable objective (one-shot, then polling independently)..."
OUT=$("${HYDRA_BIN}" objective start \
  --hub "${HUB_URL}" \
  --token "${TOKEN}" \
  --repo "local/smoke" \
  --repo-url "${BARE_REPO}" \
  --base main \
  --goal "Audit this disposable repository and report no material issues if README.md is clean" \
  --profile stabilise \
  --review adaptive \
  --request-key "smoke-codex-1" \
  --json)

OBJ_ID=$(python3 -c 'import json,sys; print(json.loads(sys.stdin.read())["objective"]["objective_id"])' <<< "${OUT}")
echo "Accepted objective: ${OBJ_ID}"

echo "5. Watching status (Ctrl+C to detach; Hub continues until script exits)..."
for _ in $(seq 1 60); do
  STATUS=$("${HYDRA_BIN}" objective status --hub "${HUB_URL}" --token "${TOKEN}" "${OBJ_ID}")
  echo "${STATUS}"
  if grep -qE 'State / Phase:\s+(COMPLETED|BLOCKED|CANCELLED)' <<< "${STATUS}"; then
    break
  fi
  sleep 5
done

echo "6. Final event log:"
"${HYDRA_BIN}" objective events --hub "${HUB_URL}" --token "${TOKEN}" "${OBJ_ID}"
