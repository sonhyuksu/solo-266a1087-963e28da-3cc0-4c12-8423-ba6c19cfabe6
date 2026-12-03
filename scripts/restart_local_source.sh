#!/usr/bin/env bash
# Restart the locally started shard source (used by scripts/local_check.sh
# through selftest.py's --restart-source hook).
#
#   bash scripts/restart_local_source.sh <repo-root> <source-url> <log-file> <pid-file> [object-id]
#
# The current server PID is read from <pid-file>, stopped, and a fresh
# uvicorn is started with the same DATA_DIR.  The new PID is written back to
# <pid-file> so the caller's cleanup can stop it.
set -euo pipefail

ROOT="${1:?repo root}"
SOURCE_URL="${2:?source url}"
LOG_FILE="${3:?log file}"
PID_FILE="${4:?pid file}"
OID="${5:-demo-archive-001}"

PORT="${SOURCE_URL##*:}"

if [[ -f "$PID_FILE" ]]; then
  OLD_PID="$(cat "$PID_FILE")"
  if [[ -n "$OLD_PID" ]] && kill -0 "$OLD_PID" 2>/dev/null; then
    kill "$OLD_PID" 2>/dev/null || true
  fi
fi

for _ in $(seq 1 40); do
  if ! curl -fsS "${SOURCE_URL}/health" >/dev/null 2>&1; then
    break
  fi
  sleep 0.25
done

DATA_DIR="$ROOT/data" OBJECT_ID="$OID" PYTHONPATH="$ROOT/shard_source" \
  nohup python3 -m uvicorn server:app --host 127.0.0.1 --port "$PORT" \
  >>"$LOG_FILE" 2>&1 &
NEW_PID=$!
echo "$NEW_PID" >"$PID_FILE"

for _ in $(seq 1 120); do
  if curl -fsS "${SOURCE_URL}/health" >/dev/null 2>&1; then
    exit 0
  fi
  sleep 0.25
done

echo "shard source did not come back healthy at ${SOURCE_URL}/health" >&2
exit 1
