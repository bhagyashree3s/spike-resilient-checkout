#!/usr/bin/env bash
# End-to-end spike test with fault injection, then a full invariant check.
#
# Needs the stack running (make up, or Postgres + Redis + mockpsp + flashsale
# serve started yourself) and the Go toolchain to build the CLI tools.
#
#   ./scripts/spike-test.sh                    # defaults below
#   UNITS=50000 USERS=150000 ./scripts/spike-test.sh
set -euo pipefail
cd "$(dirname "$0")/.."
[[ -f .env ]] && { set -a; source .env; set +a; }

API_URL="${API_URL:-http://localhost:8080}"
export PSP_URL="${PSP_URL:-http://localhost:8090}"
EVENT="${EVENT:-spike-$(date +%s)}"
UNITS="${UNITS:-50000}"
USERS="${USERS:-150000}"
PEAK="${PEAK:-6000}"          # arrivals/sec at peak
ADMIT="${ADMIT:-1500}"        # waiting-room cap: users inside at once
HOLD_TTL="${HOLD_TTL:-20s}"   # short so abandoned holds expire during the test
OUT="loadtest/results/$EVENT"
mkdir -p "$OUT" bin

go build -o bin/ ./cmd/flashsale ./cmd/loadgen

echo "== PSP fault profile: latency 50-250ms, 5% declines, 2% charged-then-timeout, 1% charged-then-500, 1% hang, 1% 500-before-charge"
curl -fsS -X PUT "$PSP_URL/admin/faults" -H 'Content-Type: application/json' -d '{
  "latency_min_ms": 50, "latency_max_ms": 250, "decline_rate": 0.05,
  "slow_after_rate": 0.02, "error_after_rate": 0.01, "hang_rate": 0.01, "error_before_rate": 0.01,
  "hang_for_ms": 6000, "rate_limit_per_sec": 3000, "outage_until_epoch": 0 }' >/dev/null

echo "== seeding $EVENT with $UNITS units (hold TTL $HOLD_TTL)"
bin/flashsale seed -event "$EVENT" -units "$UNITS" -hold-ttl "$HOLD_TTL" | tee "$OUT/seed.txt"

echo "== wave 1: $USERS users, ramp to $PEAK arrivals/s; chaos fires mid-wave"
bin/loadgen -url "$API_URL" -event "$EVENT" -users "$USERS" -peak-rate "$PEAK" -ramp 10s \
  -admit "$ADMIT" -checkout 0.8 -snipe 0.1 -hot-seats 100 -user-prefix w1 \
  -out "$OUT/wave1.json" > "$OUT/wave1.txt" &
LG=$!
sleep 8;  ./scripts/chaos-psp-outage.sh 10 | tee -a "$OUT/chaos.txt"
sleep 6;  ./scripts/chaos-redis-lost-writes.sh "$EVENT" 200 | tee -a "$OUT/chaos.txt"
wait $LG
cat "$OUT/wave1.txt"

echo "== waiting for abandoned holds to expire, then wave 2 buys what was released"
sleep 25
bin/loadgen -url "$API_URL" -event "$EVENT" -users 30000 -peak-rate 3000 -ramp 5s \
  -admit "$ADMIT" -checkout 1.0 -snipe 0 -user-prefix w2 -out "$OUT/wave2.json" > "$OUT/wave2.txt"
cat "$OUT/wave2.txt"

echo "== server metrics of interest"
curl -fsS "$API_URL/metrics" | grep -E '^flashsale_(inventory_divergence|inventory_repairs|reconciler_payments|refunds|load_shed|psp_calls|checkouts|duplicate_messages|holds_expired|tickets_issued)' \
  | tee "$OUT/metrics.txt" || true

echo "== invariant check (waits for the reconciler to settle)"
bin/flashsale check -event "$EVENT" -psp-url "$PSP_URL" -wait 180s | tee "$OUT/check.txt"
