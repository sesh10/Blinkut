# Blinkut Load Test Benchmarks (Before & After)

All numbers below were measured locally on a **16-CPU laptop** (`nproc` → `16`) with **8 CPUs allocated to Docker** (`docker info --format '{{.NCPU}}'` → `8`), running the full Docker Compose stack (Postgres 16, Redis 7, 6 Go services, Prometheus, Grafana) alongside `k6`.

> Unless noted as unpinned, `k6` was pinned to CPU cores `6,7` via `taskset -c 6,7`, leaving cores `0–5` for Docker containers.

---

## Summary of Changes Made

1. **Rebuilt stale images (`--build`):** `gateway` and `inventory` containers were previously running images built before `SHED_WAIT_MS` and `GATE_WAIT_MS` were added to the Go source, so they were still hitting the old hardcoded `750ms + 1000ms = 1750ms` wait wall. Rebuilding applied `SHED_WAIT_MS=100`, `GATE_WAIT_MS=100`, `RESERVE_PER_SKU=4`, and `RESERVE_ASYNC_COMMIT=true`.
2. **Added multi-SKU load test ([loadtest/festival.js](loadtest/festival.js)):** Tested the full festival-night shape (`500` dark stores × `20` hot products × `5` units = `50,000` units across `10,000` independent stock rows) at `3,000 RPS`.
3. **Made `POST /api/checkout` non-blocking ([internal/checkout/checkout.go](internal/checkout/checkout.go)):** Replaced synchronous `s.advance(ctx, o)` + double `SELECT` with `INSERT ... RETURNING` (`next_attempt_at=now()`), handing off `inventory /hold` and `payment /charges` to the background saga runner.
4. **Tuned the background saga runner ([internal/checkout/checkout.go](internal/checkout/checkout.go)):** Increased from `16` workers / `200ms` tick / `LIMIT 300` to `64` workers / `100ms` tick / `LIMIT 500`.
5. **Cleaned untrimmed DB/Redis bloat between runs:** Reset volumes with `docker compose down -v` (prior repeated runs had accumulated ~900 MB across untrimmed `outbox`, `orders`, `reservation`, and `webhook_seen` tables, plus ~435 MB in Redis).
6. **Raised payment timeout headroom:** Configured `PAYMENT_TIMEOUT_S=90` in `.env` and wired it into `docker-compose.yml` so burst orders have more time to drain before timing out.

---

## 1. Single-SKU Baseline RPS Sweep (`loadtest/flashsale.js`)

Before rebuilding with `SHED_WAIT_MS=100` and `GATE_WAIT_MS=100` (unpinned `k6`, `STOCK=20000`):

| Offered RPS | `reserves/s` | `p50` (ms) | `p95` (ms) | `p99` (ms) | `oversell` |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 200 | 118.96 | 4 | 12 | 18 | 0 |
| 400 | 190.14 | 17 | 1,742 | 1,751 | 0 |
| 600 | 179.83 | 29 | 1,755 | 1,762 | 0 |
| 800 | 167.67 | 26 | 1,755 | 1,764 | 0 |
| 1,000 | 142.45 | 25 | 1,756 | 1,771 | 0 |

At `RPS >= 400`, `p95` hit a flat wall at `~1.75s` (`750ms` gateway shed wait + `1000ms` inventory gate wait).

---

## 2. Single-SKU Before vs. After (`RPS=1000, STOCK=20000`)

| Metric | Before (unpinned, stale images) | `taskset -c 6,7` (stale images) | After (`taskset -c 6,7`, rebuilt `--build`) |
| :--- | :---: | :---: | :---: |
| **`p(95)` latency** | `1.75s` ✗ | `1.74s` ✗ | **`152.5ms` ✓** |
| **`http_req_failed`** | `0.00%` (0 / 62,678) | `0.00%` (0 / 63,816) | **`0.00%` (0 / 63,252) ✓** |
| **`checks_succeeded`** | `100.00%` | `100.00%` | **`100.00%`** |
| **`reservations_ok`** | `9,881` (`159.4/s`) | `11,879` (`185.8/s`) | `10,016` (`162.1/s`) |
| **`dropped_iterations`** | `445` | `1,304` | **`0`** |
| **`vus_max`** | `833` | `853` | **`500`** (max active `161`) |
| **`oversell_units`** | **`0` ✓** | **`0` ✓** | **`0` ✓** |

*Settled Postgres audit after the rebuilt run:* `available (11,261) + confirmed (8,739) + held (0) = initial (20,000)`, `released/cancelled = 1,277` (`12.75%`, matching mock `PAY_FAIL_PCT=10` + `PAY_DROP_PCT=3`).

---

## 3. Single-SKU Sell-Out & Extreme Spike (`STOCK=500`, rebuilt images)

| Metric | `RPS=1000, STOCK=500` | `RPS=5000, STOCK=500` |
| :--- | :---: | :---: |
| **Final audit** | `available: 0, confirmed: 498, held: 2, oversell: 0` | `available: 0, confirmed: 499, held: 1, oversell: 0` |
| **`reservations_ok`** | `576` *(cancelled units returned & re-bought)* | `563` *(cancelled units returned & re-bought)* |
| **`http_reqs`** | `53,817` (`858.7/s`) | **`258,066` (`4,121.4/s`)** |
| **`p(95)` latency** | **`4.07ms` ✓** | **`136.11ms` ✓** |
| **`http_req_failed`** | **`0.00%` ✓** | **`0.00%` ✓** |
| **`checks_succeeded`** | `100.00%` (37,315 / 37,315) | `100.00%` (180,339 / 180,339) |
| **`dropped_iterations`** | **`0`** | `5,693` |

---

## 4. Full Festival Test Before vs. After (`500 stores × 20 products = 50,000 units` @ `3,000 RPS`)

Script: `taskset -c 6,7 k6 run -e BASE=http://localhost:8080 -e RPS=3000 loadtest/festival.js`

| Metric | Before (sync `checkout`, bloated DB) | Before (sync `checkout`, clean DB) | Async `checkout` + 64 workers (clean DB) | Latest (+ `PAYMENT_TIMEOUT_S=90`) |
| :--- | :---: | :---: | :---: | :---: |
| **`http_req_failed`** | `33.01%` (18,830 / 57,029) ✗ | `23.79%` (11,915 / 50,084) ✗ | `0.03%` (37 / 107,562) ✓ | **`0.02%` (23 / 110,796) ✓** |
| **`p(95)` latency** | `5.43s` ✗ | `5.58s` ✗ | `2.05s` ✗ | **`1.52s`** |
| **`reservations_ok`** | `22,743` (`341.7/s`) | `20,518` (`322.0/s`) | `39,799` (`658.4/s`) | **`39,782` (`655.8/s`)** |
| **`http_reqs`** | `57,029` (`856.9/s`) | `50,084` (`785.9/s`) | `107,562` (`1,779.5/s`) | **`110,796` (`1,826.3/s`)** |
| **`POST /api/checkout` `200` RPS** | `40/s` (`333/s` 503) | `101/s` (`158/s` 503) | **`691/s` (0 503s)** | **`615/s` (0 503s)** |
| **`saga step failures`** | `11,114 context canceled` | `5,485 context canceled` | **`0`** | **`0`** |
| **`confirmed` (settled)** | — | — | `13,070` *(30s timeout)* | **`26,737` (2× more!)** |
| **`released` (settled)** | — | — | `26,729` | **`13,045`** |
| **`held` (settled)** | — | — | **`0`** | **`0`** |
| **`oversell`** | **`0` ✓** | **`0` ✓** | **`0` ✓** | **`0` ✓** |

*(Note: an intermediate run with `PAYMENT_TIMEOUT_S=90` in `.env` before it was wired into `docker-compose.yml` hit `40,800` reserves / `1,840 req/s` / `0.02%` failed / `p95 = 2.27s`, settling at `12,279` confirmed and `28,501` released.)*

### Settled breakdown of the latest `festival.js` run (`checkout.orders`)
- `available (23,263) + held (0) + confirmed (26,737) = initial (50,000)`, **`oversell = 0`**
- `CONFIRMED`: **26,737** (`67.2%`)
- `CANCELLED` (`payment_timeout`): **10,037** (`25.2%` — ~3% intentional dropped webhooks + queue drain exceeding timeout)
- `CANCELLED` (`payment_failed`): **2,988** (`7.5%` — intentional `PAY_FAIL_PCT=10` mock failures)

### Remaining Bottleneck (Single-Laptop Hardware Limit)
From `./scripts/diagnose.sh` during the latest `3,000 RPS` festival run:
- `blinkut-postgres-1`: **`320.7%` CPU** — top waits: `LWLock:WALWrite` (`636`), `running` (`631`), `LWLock:BufferContent` (`512`)
- `blinkut-gateway-1`: `131.9%` CPU
- `blinkut-inventory-1`: `56.6%` CPU
- `blinkut-checkout-1`: `44.7%` CPU
- `blinkut-redis-1`: `35.3%` CPU
- `blinkut-catalog-1`: `30.3%` CPU

---

## How to Reproduce

```bash
# Clean reset and build
docker compose down -v
truncate -s 0 logs/*.log
docker compose up -d --build

# 1. Single-SKU sell-out and spike
taskset -c 6,7 k6 run -e BASE=http://localhost:8080 -e RPS=1000 -e STOCK=500 loadtest/flashsale.js
taskset -c 6,7 k6 run -e BASE=http://localhost:8080 -e RPS=5000 -e STOCK=500 loadtest/flashsale.js

# 2. Full festival night (500 stores x 20 products x 5 units = 50,000 units)
./scripts/seed.sh
taskset -c 6,7 k6 run -e BASE=http://localhost:8080 -e RPS=3000 loadtest/festival.js

# In a second terminal ~15s into the run:
./scripts/diagnose.sh
```
