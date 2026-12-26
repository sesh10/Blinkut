// Festival night load test: 500 stores x 20 hot products x 5 units = 50,000 units.
// Usage:
//   ./scripts/seed.sh
//   taskset -c 6,7 k6 run -e BASE=http://localhost:8080 -e RPS=3000 loadtest/festival.js
import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';
import exec from 'k6/execution';

const BASE = __ENV.BASE || 'http://localhost:8080';
const RPS = Number(__ENV.RPS || 3000);
const STORES = Number(__ENV.STORES || 500);
const PRODUCTS = Number(__ENV.PRODUCTS || 20);
const reserved = new Counter('reservations_ok');
const soldOut = new Counter('sold_out_409');
const throttled = new Counter('throttled_429');

http.setResponseCallback(http.expectedStatuses(200, 201, 409, 429)); // 409/429 are correct answers

export const options = {
  scenarios: {
    festival: {
      executor: 'ramping-arrival-rate',
      startRate: 200,
      timeUnit: '1s',
      preAllocatedVUs: 500,
      maxVUs: 3000,
      stages: [
        { target: RPS, duration: '15s' },
        { target: RPS, duration: __ENV.HOLD || '45s' },
      ],
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: [`p(95)<${__ENV.P95_MS || 800}`],
  },
};

export function setup() {
  // Mint load-test users quickly without resetting the seeded store-1..500 rows.
  const r = http.post(
    `${BASE}/api/eval/setup`,
    JSON.stringify({ store_id: 'load-store', product_id: 'festival-users', stock: 0, users: Number(__ENV.USERS || 5000) }),
    { timeout: '60s' },
  );
  if (r.status !== 200) exec.test.abort(`setup failed: ${r.status} (is EVAL_ENABLED=true?)`);
  return { users: r.json('users') };
}

export default function (data) {
  const u = data.users[exec.scenario.iterationInTest % data.users.length];
  const headers = { Authorization: `Bearer ${u.token}` };
  const storeId = `store-${1 + Math.floor(Math.random() * STORES)}`;
  const productId = `hot-${1 + Math.floor(Math.random() * PRODUCTS)}`;

  if (Math.random() < 0.3) {
    http.get(`${BASE}/api/stores/${storeId}/products`);
    return;
  }

  const r = http.post(
    `${BASE}/api/cart/reserve`,
    JSON.stringify({ store_id: storeId, product_id: productId, qty: 1 }),
    { headers },
  );
  check(r, { 'reserve answered correctly': (x) => [201, 409, 429].includes(x.status) });
  if (r.status === 409) {
    soldOut.add(1);
    return;
  }
  if (r.status === 429) {
    throttled.add(1);
    return;
  }
  if (r.status !== 201) return;

  reserved.add(1);
  const resId = r.json('reservation_id');
  http.post(
    `${BASE}/api/checkout`,
    JSON.stringify({ reservation_id: resId }),
    { headers: { ...headers, 'Idempotency-Key': resId } },
  );
}

export function teardown() {
  console.log(
    `festival run done (${STORES} stores x ${PRODUCTS} products). Verify aggregate invariant in Postgres:\n` +
    `docker compose exec -T postgres psql -U postgres -d blinkut -c "` +
    `SELECT sum(initial) AS initial, sum(available) AS available, count(*) AS skus ` +
    `FROM inventory.stock WHERE store_id LIKE 'store-%';"`,
  );
}
