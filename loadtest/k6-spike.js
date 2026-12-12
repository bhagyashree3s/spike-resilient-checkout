// k6 spike profile for distributed runs (k6 operator / k6 cloud), as an
// alternative to cmd/loadgen when one machine can't generate enough load.
//
//   k6 run -e BASE_URL=http://localhost:8080 -e EVENT=drop-1 loadtest/k6-spike.js
//
// Shape: 0 -> PEAK new buyers/s in 30 s, hold for HOLD, drop off sharply.
// Each iteration is one buyer: reserve (with retries on 503 honouring
// Retry-After, same Idempotency-Key), then 80% pay.
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter } from 'k6/metrics';

const BASE = __ENV.BASE_URL || 'http://localhost:8080';
const EVENT = __ENV.EVENT || 'drop-1';
const PEAK = parseInt(__ENV.PEAK || '5000', 10);
const HOLD = __ENV.HOLD || '5m';

const soldOut = new Counter('sold_out');
const confirmed = new Counter('confirmed');

export const options = {
  scenarios: {
    drop: {
      executor: 'ramping-arrival-rate',
      startRate: 0,
      timeUnit: '1s',
      preAllocatedVUs: 2000,
      maxVUs: 20000,
      stages: [
        { target: PEAK, duration: '30s' }, // the drop opens
        { target: PEAK, duration: HOLD },  // sustained demand
        { target: 0, duration: '30s' },    // falls off sharply
      ],
    },
  },
  thresholds: {
    'http_req_duration{name:reserve}': ['p(99)<500'],
    'http_req_failed{name:reserve}': ['rate<0.01'],
  },
};

function uuid() {
  return 'xxxxxxxxxxxx4xxxyxxxxxxxxxxxxxxx'.replace(/[xy]/g, (c) => {
    const r = (Math.random() * 16) | 0;
    return (c === 'x' ? r : (r & 0x3) | 0x8).toString(16);
  });
}

// Exponential backoff with full jitter, never sooner than Retry-After.
function backoff(attempt, retryAfterSec) {
  const ceiling = Math.min(3, 0.1 * Math.pow(2, attempt));
  return Math.max(Math.random() * ceiling, retryAfterSec || 0);
}

function post(url, body, headers, name) {
  let res;
  for (let attempt = 0; attempt < 4; attempt++) {
    res = http.post(url, body, { headers, tags: { name } });
    if (res.status !== 503 && res.status < 500 && res.status !== 0) return res;
    sleep(backoff(attempt, parseInt(res.headers['Retry-After'] || '0', 10)));
  }
  return res;
}

export default function () {
  const user = `k6-${__VU}-${__ITER}`;
  const headers = { 'X-User-ID': user, 'Idempotency-Key': uuid(), 'Content-Type': 'application/json' };
  const res = post(`${BASE}/v1/events/${EVENT}/reservations`, '{}', headers, 'reserve');
  check(res, { 'reserve answered': (r) => [200, 201, 409].includes(r.status) });
  if (res.status === 409) {
    soldOut.add(1);
    return;
  }
  if (res.status !== 201 && res.status !== 200) return;
  if (Math.random() > 0.8) return; // abandons; the hold will expire

  sleep(Math.random() * 2);
  const id = res.json('id');
  const co = post(`${BASE}/v1/reservations/${id}/checkout`, null, { 'X-User-ID': user }, 'checkout');
  if (co.status === 200) confirmed.add(1);
}
