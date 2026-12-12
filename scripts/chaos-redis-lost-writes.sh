#!/usr/bin/env bash
# Simulate a Redis failover that lost recent writes: take N units that Postgres
# says are held or sold and put them back into Redis' free sets.
#
# Redis will now offer those units to new buyers. Expect: every such attempt is
# rejected by the Postgres unique index (flashsale_inventory_divergence_total
# goes up), the buyer silently gets a different unit, nothing is sold twice, and
# the conservation check removes the bad entries from Redis.
set -euo pipefail
EVENT="${1:?usage: chaos-redis-lost-writes.sh EVENT [N]}"
N="${2:-200}"
BUCKETS="${INVENTORY_BUCKETS:-16}"

if [[ -z "${PSQL:-}" ]]; then
  if command -v psql >/dev/null; then PSQL="psql ${DATABASE_URL:?set DATABASE_URL}"
  else PSQL="docker compose exec -T postgres psql -U flashsale -d flashsale"; fi
fi
if [[ -z "${REDIS_CLI:-}" ]]; then
  if command -v redis-cli >/dev/null; then REDIS_CLI="redis-cli -h ${REDIS_HOST:-localhost} -p ${REDIS_PORT:-6379}"
  else REDIS_CLI="docker compose exec -T redis redis-cli"; fi
fi

units=$($PSQL -At -c "SELECT unit_id FROM reservations
  WHERE event_id = '$EVENT' AND status IN ('HELD','PAYING','CONFIRMED')
  ORDER BY random() LIMIT $N")
count=0
cmds=""
for u in $units; do
  cmds+="SADD inv:{$EVENT:$(( u % BUCKETS ))}:free $u"$'\n'
  count=$((count + 1))
done
printf '%s' "$cmds" | $REDIS_CLI >/dev/null
echo "chaos: put $count owned units back into Redis free sets (simulated lost writes)"
