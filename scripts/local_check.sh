#!/usr/bin/env bash
# One-command verification WITHOUT Docker: seed data, run unit tests, start
# both uvicorn apps on localhost, run the full selftest (includes on-disk
# repair/concurrency checks; it backs up and restores data/) and the demo,
# then stop the servers.  Used in environments without a Docker daemon and
# as the fast local regression path.
#
#   bash scripts/local_check.sh
#
# Override ports if needed: API_PORT=8000 SOURCE_PORT=8081 bash scripts/local_check.sh
set -u
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PYTHON="${PYTHON:-python3}"
API_PORT="${API_PORT:-8000}"
SOURCE_PORT="${SOURCE_PORT:-8081}"
API_URL="http://127.0.0.1:${API_PORT}"
SOURCE_URL="http://127.0.0.1:${SOURCE_PORT}"
OID="${OBJECT_ID:-demo-archive-001}"
LOG_DIR="$(mktemp -d /tmp/arc-local-check.XXXXXX)"
SOURCE_PID_FILE="$LOG_DIR/source.pid"

SRC_PID=""
API_PID=""
cleanup() {
  [[ -n "$API_PID" ]] && kill "$API_PID" 2>/dev/null || true
  # The restart-persistence check replaces the shard source; prefer the PID
  # recorded by that helper (pid file may exist even when the command did not
  # set a variable).
  if [[ -f "$SOURCE_PID_FILE" ]]; then
    NEW_SRC_PID="$(cat "$SOURCE_PID_FILE" 2>/dev/null || true)"
    [[ -n "$NEW_SRC_PID" ]] && kill "$NEW_SRC_PID" 2>/dev/null || true
  fi
  [[ -n "$SRC_PID" ]] && kill "$SRC_PID" 2>/dev/null || true
  wait 2>/dev/null || true
  echo "[local-check] logs kept in $LOG_DIR"
}
trap cleanup EXIT

echo "[local-check] root=$ROOT logs=$LOG_DIR"

echo "[local-check] 1/4 seed demo data"
"$PYTHON" "$ROOT/shard_source/seed.py" --data-dir "$ROOT/data" --object-id "$OID"

echo "[local-check] 2/4 unit tests"
PYTHONPATH="$ROOT/api" "$PYTHON" -m unittest discover -s "$ROOT/tests" -v
UT=$?
if [[ $UT -ne 0 ]]; then
  echo "[local-check] unit tests FAILED ($UT)"
  exit 1
fi

echo "[local-check] 3/4 start shard-source on :$SOURCE_PORT and api on :$API_PORT"
DATA_DIR="$ROOT/data" OBJECT_ID="$OID" PYTHONPATH="$ROOT/shard_source" \
  nohup "$PYTHON" -m uvicorn server:app --host 127.0.0.1 --port "$SOURCE_PORT" \
  >"$LOG_DIR/source.log" 2>&1 &
SRC_PID=$!
echo "$SRC_PID" >"$SOURCE_PID_FILE"

MANIFEST_URL="$SOURCE_URL/manifest/$OID" \
SHARD_SOURCE_BASE_URL="$SOURCE_URL" \
SHARD_TIMEOUT_SECONDS="${SHARD_TIMEOUT_SECONDS:-2}" MANIFEST_RETRIES=30 \
PYTHONPATH="$ROOT/api" \
  nohup "$PYTHON" -m uvicorn app.main:app --host 127.0.0.1 --port "$API_PORT" \
  >"$LOG_DIR/api.log" 2>&1 &
API_PID=$!

curl -fsS --retry 60 --retry-connrefused --retry-delay 1 "$SOURCE_URL/health" -o /dev/null \
  || { echo "shard-source failed to start; see $LOG_DIR/source.log"; exit 1; }
curl -fsS --retry 60 --retry-connrefused --retry-delay 1 "$API_URL/healthz" -o /dev/null \
  || { echo "api failed to start; see $LOG_DIR/api.log"; exit 1; }
echo "[local-check] both services healthy"

echo "[local-check] 4/4 selftest + demo"
"$PYTHON" "$ROOT/scripts/selftest.py" \
  --api "$API_URL" --source "$SOURCE_URL" \
  --object-id "$OID" \
  --data-dir "$ROOT/data" \
  --restart-source "bash '$ROOT/scripts/restart_local_source.sh' '$ROOT' '$SOURCE_URL' '$LOG_DIR/source.log' '$SOURCE_PID_FILE' '$OID'" \
  --original "$ROOT/data/objects/$OID/object.bin"
ST=$?

API_URL="$API_URL" SOURCE_URL="$SOURCE_URL" OBJECT_ID="$OID" \
ORIGINAL="$ROOT/data/objects/$OID/object.bin" \
  bash "$ROOT/scripts/demo.sh"
DT=$?

if [[ $ST -ne 0 || $DT -ne 0 ]]; then
  echo "[local-check] FAILED selftest=$ST demo=$DT; logs: $LOG_DIR"
  echo "----- api log tail -----"; tail -40 "$LOG_DIR/api.log" || true
  echo "----- source log tail -----"; tail -40 "$LOG_DIR/source.log" || true
  exit 1
fi
echo "[local-check] ALL CHECKS PASSED (unit tests + selftest 119 + demo)"
