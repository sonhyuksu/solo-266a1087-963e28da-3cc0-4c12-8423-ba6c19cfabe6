#!/usr/bin/env bash
# Cross-stripe read demonstration for the archive range-recovery stack.
#
# Works against `docker compose up` defaults (localhost:8000 / :8081) or
# against locally started uvicorn processes by overriding:
#   API_URL=http://127.0.0.1:8000 SOURCE_URL=http://127.0.0.1:8081 bash scripts/demo.sh
#
# It walks through: baseline cross-stripe read -> corrupt-slice recovery ->
# timeout-slice recovery -> unrecoverable segment rejection -> cleanup.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
API_URL="${API_URL:-http://127.0.0.1:8000}"
SOURCE_URL="${SOURCE_URL:-http://127.0.0.1:8081}"
OID="${OBJECT_ID:-demo-archive-001}"
OFFSET="${OFFSET:-65480}"
LENGTH="${LENGTH:-160}"
ORIGINAL="${ORIGINAL:-$ROOT/data/objects/$OID/object.bin}"

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

c_green() { printf '\033[1;32m%s\033[0m\n' "$*"; }
c_blue()  { printf '\033[1;36m%s\033[0m\n' "$*"; }
c_red()   { printf '\033[1;31m%s\033[0m\n' "$*"; }
step()    { printf '\n%s\n' "----------------------------------------------------------------"; c_blue "STEP $*"; }

need_file() {
  if [[ ! -f "$ORIGINAL" ]]; then
    c_red "Original object not found at $ORIGINAL"
    echo "Generate it first: python3 shard_source/seed.py --data-dir data"
    exit 2
  fi
}

# Compare a served segment with the original object slice and print a short
# ASCII rendering around the planted cross-stripe marker.
verify_segment() {
  local segment="$1" label="$2"
  OFFSET="$OFFSET" LENGTH="$LENGTH" ORIGINAL="$ORIGINAL" SEG="$segment" python3 - <<'PY'
import os, sys
from pathlib import Path
orig = Path(os.environ["ORIGINAL"]).read_bytes()
seg = Path(os.environ["SEG"]).read_bytes()
off = int(os.environ["OFFSET"]); length = int(os.environ["LENGTH"])
expected = orig[off:off+length]
ok = seg == expected
print(f"  compare {os.path.basename(os.environ['SEG'])} ({len(seg)} bytes) "
      f"vs object[{off}:{off+length}] ({len(expected)} bytes): "
      f"{'IDENTICAL' if ok else 'MISMATCH'}")
marker = b"<<<CROSS-STRIPE-MARKER@65536>>>"
idx = seg.find(marker)
if idx >= 0:
    print("  marker visible in response at segment offset", idx, "->", marker.decode())
preview = seg[max(0, idx-8): idx+len(marker)+8] if idx >= 0 else seg[:80]
print("  preview:", preview.decode("ascii", errors="replace"))
sys.exit(0 if ok else 1)
PY
}

curl_json() { curl -fsS --max-time 20 "$@"; }

need_file

step "0. health checks and fault reset"
curl -fsS --max-time 10 "$SOURCE_URL/health" && echo
curl -fsS --max-time 10 "$API_URL/healthz" && echo
curl_json -X POST "$SOURCE_URL/faults/reset" >/dev/null && c_green "faults cleared"

step "1. baseline cross-stripe request (offset=$OFFSET length=$LENGTH)"
echo "  curl -sS -D $TMP/h0 -o $TMP/seg0.bin \\"
echo "    '$API_URL/api/v1/objects/$OID/range?offset=$OFFSET&length=$LENGTH'"
curl -sS --max-time 30 -D "$TMP/h0" -o "$TMP/seg0.bin" \
  "$API_URL/api/v1/objects/$OID/range?offset=$OFFSET&length=$LENGTH"
grep -iE '^(HTTP/|content-length|x-stripes-accessed|x-recovered-stripes|x-verification)' "$TMP/h0" | sed 's/^/  /'
verify_segment "$TMP/seg0.bin" baseline
c_green "Baseline cross-stripe read matches the original bytes."

step "2. corrupt the NEEDED slice stripe=1/slice=a, then repeat the request"
echo "  curl -sS -X POST '$SOURCE_URL/faults' -H 'Content-Type: application/json' \\"
echo "    -d '{\"object_id\":\"$OID\",\"stripe\":1,\"slice\":\"a\",\"mode\":\"corrupt\"}'"
curl_json -X POST "$SOURCE_URL/faults" -H 'Content-Type: application/json' \
  -d "{\"object_id\":\"$OID\",\"stripe\":1,\"slice\":\"a\",\"mode\":\"corrupt\"}" | python3 -m json.tool | sed 's/^/  /'
curl -sS --max-time 30 -D "$TMP/h1" -o "$TMP/seg1.bin" \
  "$API_URL/api/v1/objects/$OID/range?offset=$OFFSET&length=$LENGTH"
grep -iE '^(HTTP/|content-length|x-stripes-accessed|x-recovered-stripes)' "$TMP/h1" | sed 's/^/  /'
verify_segment "$TMP/seg1.bin" corrupt-recovery
c_green "Corrupt slice detected by SHA-256; stripe 1 reconstructed a=b XOR p and re-verified."

step "3. simulate TIMEOUT on needed stripe=0/slice=b"
curl_json -X POST "$SOURCE_URL/faults/reset" >/dev/null
curl_json -X POST "$SOURCE_URL/faults" -H 'Content-Type: application/json' \
  -d "{\"object_id\":\"$OID\",\"stripe\":0,\"slice\":\"b\",\"mode\":\"timeout\",\"sleep_ms\":8000}" \
  | python3 -m json.tool | sed 's/^/  /'
echo "  (API slice timeout is shorter than 8s; the timed-out slice triggers reconstruction)"
curl -sS --max-time 60 -D "$TMP/h2" -o "$TMP/seg2.bin" \
  "$API_URL/api/v1/objects/$OID/range?offset=$OFFSET&length=$LENGTH"
grep -iE '^(HTTP/|content-length|x-stripes-accessed|x-recovered-stripes)' "$TMP/h2" | sed 's/^/  /'
verify_segment "$TMP/seg2.bin" timeout-recovery
c_green "Timed-out slice treated as missing; stripe 0 reconstructed and digest-checked."

step "4. make stripe 1 unrecoverable: corrupt a AND timeout p"
curl_json -X POST "$SOURCE_URL/faults/reset" >/dev/null
curl_json -X POST "$SOURCE_URL/faults" -H 'Content-Type: application/json' \
  -d "{\"object_id\":\"$OID\",\"stripe\":1,\"slice\":\"a\",\"mode\":\"corrupt\"}" >/dev/null
curl_json -X POST "$SOURCE_URL/faults" -H 'Content-Type: application/json' \
  -d "{\"object_id\":\"$OID\",\"stripe\":1,\"slice\":\"p\",\"mode\":\"timeout\",\"sleep_ms\":8000}" >/dev/null
echo "  curl -sS -w '\\nHTTP %{http_code}\\n' '$API_URL/api/v1/objects/$OID/range?offset=$OFFSET&length=$LENGTH'"
set +e
HTTP_CODE="$(curl -sS --max-time 60 -o "$TMP/err.json" -w '%{http_code}' \
  "$API_URL/api/v1/objects/$OID/range?offset=$OFFSET&length=$LENGTH")"
set -e
echo "  HTTP status: $HTTP_CODE"
python3 - "$TMP/err.json" "$HTTP_CODE" <<'PY'
import json, sys
from pathlib import Path
body = Path(sys.argv[1]).read_text()
code = sys.argv[2]
try:
    err = json.loads(body)
except json.JSONDecodeError:
    print(body[:500]); sys.exit(1)
print(json.dumps(err, indent=2, ensure_ascii=False))
assert code == "502", f"expected 502, got {code}"
assert err["error"] == "stripe_blocked"
assert [b["stripe"] for b in err["blocked_stripes"]] == [1]
print("  -> segment rejected; blocked stripe reported:",
      [b["stripe"] for b in err["blocked_stripes"]])
PY
c_red "Whole segment refused (502) with blocked stripe 1 -- no unverified bytes returned."

step "5. clear faults and confirm service restored"
curl_json -X POST "$SOURCE_URL/faults/reset" | python3 -m json.tool | sed 's/^/  /'
curl -sS --max-time 30 -o "$TMP/seg3.bin" \
  "$API_URL/api/v1/objects/$OID/range?offset=$OFFSET&length=$LENGTH"
verify_segment "$TMP/seg3.bin" restored
c_green "Demo complete: cross-stripe read, single-slice recovery (corrupt + timeout), and blocked-segment rejection all behave as specified."
