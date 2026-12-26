// k6 run -e BASE=https://your-host -e RPS=3000 loadtest/flashsale.js
import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';
import exec from 'k6/execution';

const BASE = __ENV.BASE || 'http://localhost:8080';
const RPS = Number(__ENV.RPS || 3000);
const sku = { store_id: 'load-store', product_id: 'hot-1' };
const oversell = new Counter('oversell_units');
const reserved = new Counter('reservations_ok');
http.setResponseCallback(http.expectedStatuses(200, 201, 409, 429)); // 409/429 are correct answers

export const options = {
  scenarios: { spike: { executor: 'ramping-arrival-rate', startRate: 100, timeUnit: '1s',
    preAllocatedVUs: 500, maxVUs: 3000,
    stages: [{ target: RPS, duration: '15s' }, { target: RPS, duration: __ENV.HOLD || '45s' }] } },
  thresholds: { oversell_units: ['count==0'], http_req_failed: ['rate<0.01'], http_req_duration: [`p(95)<${__ENV.P95_MS || 800}`] },
};

export function setup() {
  const r = http.post(`${BASE}/api/eval/setup`, JSON.stringify({ ...sku, stock: Number(__ENV.STOCK || 500), users: 5000 }), { timeout: '60s' });
  if (r.status !== 200) exec.test.abort(`setup failed: ${r.status} (is EVAL_ENABLED=true?)`);
  return { users: r.json('users') };
}

export default function (data) {
  const u = data.users[exec.scenario.iterationInTest % data.users.length];
  const headers = { Authorization: `Bearer ${u.token}` };
  if (Math.random() < 0.3) { http.get(`${BASE}/api/stores/${sku.store_id}/products`); return; }
  const r = http.post(`${BASE}/api/cart/reserve`, JSON.stringify({ ...sku, qty: 1 }), { headers });
  check(r, { 'reserve answered correctly': (x) => [201, 409, 429].includes(x.status) });
  if (r.status !== 201) return;
  reserved.add(1);
  http.post(`${BASE}/api/checkout`, JSON.stringify({ reservation_id: r.json('reservation_id') }),
    { headers: { ...headers, 'Idempotency-Key': r.json('reservation_id') } });
}

export function teardown() {
  const a = http.get(`${BASE}/api/eval/stock?store_id=${sku.store_id}&product_id=${sku.product_id}`).json();
  console.log(`audit: ${JSON.stringify(a)}`);
  if (a.available + a.held + a.confirmed !== a.initial) exec.test.abort('stock invariant broken');
  oversell.add(a.oversell);
}
