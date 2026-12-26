# Blinkut Flash Sale

Zero-oversell flash sale backend in Go, Postgres and Redis Streams.

```mermaid
flowchart LR
  C[Client] --> G[gateway: auth, limits, waiting room]
  G --> R[catalog: read model]
  G --> I[inventory: source of truth]
  G --> O[checkout: saga]
  O --> I
  O --> P[payment mock]
  P -- signed webhook --> G
  I -- outbox --> S[(Redis Streams)]
  O -- outbox --> S
  S --> R
  S --> N[notifier]
```

## Run
    cp .env.example .env          # change the two tokens
    mkdir -p logs && docker compose up --build -d
    go test ./test/ -v            # needs local Postgres and Redis (DATABASE_URL, REDIS_URL)

## Why it cannot oversell
Invariant: `available + held + confirmed = initial` and `available >= 0`.

    UPDATE stock SET available = available - qty WHERE sku = ? AND available >= qty

Analogy: one turnstile per product; checking the count and taking a unit are a single motion.
Trace with available = 1 and buyers A, B:
1. A's UPDATE locks the row and sets available to 0.
2. B's UPDATE waits on that lock.
3. A commits its reservation and outbox event together.
4. Postgres re-checks B's condition (0 >= 1 is false), 0 rows, B gets 409.

## Saga
`CREATED -> PENDING_PAYMENT -> PAID -> CONFIRMED`. Failure or timeout: `CANCELLING -> CANCELLED` (stock released).
Late payment or lost stock: `REFUNDING -> REFUNDED`. State is in Postgres, so a crashed service resumes.
Checkout extends the reservation TTL past the payment deadline.

## Spike protection
Per-user token bucket (`RATE_RPS`, `RATE_BURST`), FIFO waiting room per SKU (`ADMIT_RPS`, `ADMIT_BURST`),
bounded in-flight reservations (`MAX_INFLIGHT`), 429 with Retry-After. The catalog never calls inventory.

## Operations
    docker compose run --rm gateway replay       # rebuild read model from the stream
    docker compose run --rm gateway dlq-replay   # re-drive dead letters
    ./scripts/chaos.sh                           # kill the notifier mid-flow and recover
    ./scripts/seed.sh                            # 500 stores, 50,000 units
    k6 run -e BASE=https://host -e RPS=3000 loadtest/flashsale.js

Grafana: http://localhost:3000 (admin/admin), dashboard "Blinkut RED".

## AI ops (MCP)
Build the MCP server binary:

    go build -o opsmcp ./cmd/opsmcp

Configure Gemini CLI in `.gemini/settings.json` (replace `<path-to-blinkut>` with your local repo path):

```json
{
  "mcpServers": {
    "blinkut-ops": {
      "command": "<path-to-blinkut>/opsmcp",
      "cwd": "<path-to-blinkut>",
      "env": {
        "LOG_DIR": "<path-to-blinkut>/logs",
        "PROM_URL": "http://localhost:9090"
      }
    }
  }
}
```

Start Gemini CLI from the repo root, verify the server with `/mcp` (should show `blinkut-ops` ready with 3 tools), and ask:
*"Why did checkout errors spike at 20:03?"* The client calls `error_spike`, `trace` and `metrics` (times are IST by default; override with `OPS_TZ`).

## Limits
- Single Postgres and Redis (no HA). Streams and outbox are not trimmed.
- The replay command assumes the stream holds the full history.
- Not built: nearest-store fulfilment, restock suggestions, Kubernetes manifests.

## Documentation
- [ARCHITECTURE.md](ARCHITECTURE.md) — system diagram, Postgres/Redis data model, invariants, and trade-offs.
- [BENCHMARKS.md](BENCHMARKS.md) — verified before/after load test results (`flashsale.js` and `festival.js`).
- [WALKTHROUGH.md](WALKTHROUGH.md) — full codebase walkthrough and 20-minute video guide.
- [docs/openapi.yaml](docs/openapi.yaml) and [docs/events.md](docs/events.md) — HTTP and event contracts.

## Test Logins & Endpoints
- **Grafana:** `http://localhost:3000` (`admin` / `admin`), dashboard **Blinkut RED**.
- **Prometheus:** `http://localhost:9090` (localhost only).
- **Load/Eval users:** When `EVAL_ENABLED=true`, `POST /api/eval/setup` seeds stock and mints bearer tokens for test buyers; `GET /api/eval/stock` audits `available + held + confirmed = initial`.
- **Health check:** `GET /healthz` → `ok`.

## Feature Status
| ID | Requirement | Status | Implementation |
| :--- | :--- | :---: | :--- |
| M1 | Services, OpenAPI, event schemas, auth | Done | `docs/openapi.yaml`, `docs/events.md`, HMAC bearer + `X-Internal-Token` |
| M2 | Zero-oversell inventory with TTL | Done | Single-CTE atomic `UPDATE`, `CHECK (available >= 0)`, TTL expiry loop |
| M3 | Idempotent checkout saga + signed webhooks | Done | Async `INSERT ... RETURNING`, `SKIP LOCKED` runner (64 workers), HMAC mock provider |
| M4 | Outbox, ordered streams, CQRS sync, replay | Done | Transactional outbox + advisory-lock relay, Redis Streams, versioned Lua projection |
| M5 | Rate limit, waiting room, backpressure, cache | Done | Redis token bucket & FIFO room, gateway bulkhead, inventory per-SKU gate, 500ms cache |
| M6 | Load tests (RPS, p95, error rate, 0 oversell) | Done | `loadtest/flashsale.js`, `loadtest/festival.js` — see [BENCHMARKS.md](BENCHMARKS.md) |
| M7 | Logs, correlation IDs, RED metrics, AI ops MCP | Done | `slog` JSON logs, `X-Request-ID`, Prometheus/Grafana, `cmd/opsmcp` |
| G1 | Chaos test (kill consumer mid-flow) | Done | `scripts/chaos.sh` (kills & recovers `notifier`) |
| G2 | Dead-letter queue + replay | Done | `events.dlq` after 5 retries, `docker compose run --rm gateway dlq-replay` |

## AI Usage Log
- Used AI coding assistance for load test analysis (`scripts/diagnose.sh` interpretation), adding the multi-SKU festival load test (`loadtest/festival.js`), refactoring `POST /api/checkout` to non-blocking saga handoff with tuned worker concurrency, diagnosing and fixing the JSON-RPC notification ID reuse bug in `cmd/opsmcp/main.go`, and drafting `ARCHITECTURE.md`, `BENCHMARKS.md`, and `WALKTHROUGH.md`.
- Configured `.gemini/settings.json` to connect Gemini CLI to the local `blinkut-ops` MCP server (`opsmcp`).
- All code changes, invariants, and load test numbers were verified locally against Postgres, Redis, and `k6`.

## Tuning notes
- `DB_CONNS` (default 50) is the Postgres pool size per service. Keep `sum(pools) < max_connections` (compose sets 200).
- Reserve is a single SQL statement (stock decrement, reservation and outbox event commit together), so the hot-row lock is held for one round trip.
- `held` in the audit is stock in flight (reserved, awaiting payment or TTL). After a run it drains to 0 within about two minutes; `available + held + confirmed = initial` holds at every instant.
- If the gateway times out while inventory still commits, that reservation is held until its TTL (`RESERVATION_TTL_S`, default 120 s) and then returns to stock. It cannot oversell.
- `RESERVE_ASYNC_COMMIT=true` (default false) makes only the reserve statement skip the WAL flush wait. If disk sync is slow (check with `docker compose exec postgres pg_test_fsync -s 2 -f /var/lib/postgresql/data/f.tmp`), one hot row is limited to about `1 / fsync time` reserves per second. The trade-off: a Postgres crash can lose the last ~0.5 s of reservations. They vanish atomically with their stock decrements (no oversell, no double charge), customers get a 409 at checkout, and the catalog may briefly show stale counts. Confirm, release and setup stay durable.

## Finding a bottleneck
Run `scripts/diagnose.sh` in a second terminal during a k6 run. It shows what Postgres sessions wait on, CPU per container,
p95 per service and route (from the RED metrics), request rates by status, gateway shedding reasons and saga failures.

## Hot-row control
`RESERVE_PER_SKU` (default 4, 0 disables) caps concurrent reserve transactions per product inside inventory.
Measured on a multi-core Postgres, unbounded writers on one row spent most CPU on lock waits (`Lock:transactionid`, `Lock:tuple`),
capping one product near 180 reserves/s with p95 above 2 s. Waiters beyond the cap queue in-process for up to 1 s, then get 429 with Retry-After.
`scripts/sweep.sh` compares settings on your machine.

## Capacity and shedding policy
Measured on a laptop running the whole stack plus k6 in Docker: one hot product sustained about 180 reserves/s for any `RESERVE_PER_SKU` from 0 to 8,
so the limit was total CPU, not row locking. Excess load is shed with 429 after at most `SHED_WAIT_MS` (gateway, default 750) plus `GATE_WAIT_MS`
(inventory, default 1000). Those two waits are why the p95 of an overloaded run sits near 1.75 s. Lower them (for example 100 each) to reject
faster; the cost is that a burst may be shed before it reaches stock that is still available (never oversold). `scripts/rps_sweep.sh` plots latency against offered load.
