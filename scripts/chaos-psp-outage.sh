#!/usr/bin/env bash
# Make the mock PSP return 503 for every charge for N seconds.
# Expect: circuit breaker opens within a few calls, checkouts get a fast 503 +
# Retry-After (no charge attempted), holds are kept, breaker half-opens and
# closes once the PSP recovers.
set -euo pipefail
SECONDS_DOWN="${1:-15}"
PSP_URL="${PSP_URL:-http://localhost:8090}"
until=$(( $(date +%s) + SECONDS_DOWN ))
curl -fsS -X PUT "$PSP_URL/admin/faults" -H 'Content-Type: application/json' \
  -d "{\"outage_until_epoch\": $until}" >/dev/null
echo "chaos: PSP outage for ${SECONDS_DOWN}s (until $(date -d "@$until" +%T 2>/dev/null || echo "$until"))"
