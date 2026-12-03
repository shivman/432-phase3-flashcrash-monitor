#!/usr/bin/env bash
# End-to-end smoke: bring the stack up, crash NVDA, require one critical alert.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
API="${API:-http://localhost:8080}"

echo "== smoke: ensure .env =="
test -f .env || cp .env.example .env

echo "== smoke: make up =="
make up

echo "== smoke: wait for /healthz =="
ok=0
for i in $(seq 1 60); do
  if curl -sf "$API/healthz" >/dev/null; then
    ok=1
    break
  fi
  sleep 2
done
if [[ "$ok" -ne 1 ]]; then
  echo "FAIL: alert-api /healthz never became ready"
  exit 1
fi

echo "== smoke: make demo-crash =="
make demo-crash

echo "== smoke: wait for critical NVDA alert =="
found=0
for i in $(seq 1 30); do
  body="$(curl -sf "$API/api/v1/alerts?symbol=NVDA&severity=critical&limit=5" || true)"
  if echo "$body" | grep -q '"severity":"critical"'; then
    found=1
    break
  fi
  # json.tool pretty print uses spaces; also match without compact form
  if echo "$body" | grep -q '"severity": "critical"'; then
    found=1
    break
  fi
  sleep 1
done

if [[ "$found" -ne 1 ]]; then
  echo "FAIL: no critical NVDA alert via $API/api/v1/alerts"
  curl -s "$API/api/v1/alerts?symbol=NVDA&limit=5" || true
  exit 1
fi

echo "PASS: critical NVDA alert present"
exit 0
