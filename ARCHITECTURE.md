# Blinkut Flash Sale — Architecture

Zero-oversell flash sale backend designed for **500 dark stores × 20 hot products (50,000 units)** under high concurrency spikes, built with **Go 1.23**, **PostgreSQL 16**, and **Redis 7 Streams**.

---

## 1. System Diagram

```mermaid
flowchart LR
  C[Client] -->|HTTPS / Bearer Token| G[gateway :8080]
  G -->|GET products| R[catalog :8081]
  G -->|POST reserve| I[inventory :8082]
  G -->|POST checkout / GET order| O[checkout :8083]
  O -->|hold / confirm / release| I
  O -->|POST /charges| P[payment :8084]
  P -->|HMAC-signed webhook| G
  I -->|50ms outbox relay| S[(Redis Streams)]
  O -->|50ms outbox relay| S
  S -->|inventory.events| R
  S -->|order.events| N[notifier :8085]
  I --- PG[(PostgreSQL 16)]
  O --- PG
  G --- S
  R --- S
  N --- S
```

All 6 services are compiled from **one Go binary** ([cmd/blinkut/main.go](cmd/blinkut/main.go)). Only `gateway:8080` is public; internal services verify `X-Internal-Token` using constant-time `hmac.Equal`. Prometheus (`127.0.0.1:9090`) and Grafana (`127.0.0.1:3000`) bind to localhost only.

---

## 2. Data Model

### PostgreSQL 16 (isolated schemas per service)

#### `inventory` schema ([internal/inventory/inventory.go](internal/inventory/inventory.go))
- **`inventory.stock`** — source of truth for shelf inventory
  - Primary key: `(store_id, product_id)` (10,000 independent rows for 500 stores × 20 products)
  - Columns: `initial INT NOT NULL`, `available INT NOT NULL CHECK (available >= 0)`, `version BIGINT NOT NULL DEFAULT 1`
- **`inventory.reservation`** — individual held/confirmed/released/voided holds
  - Primary key: `id TEXT`
  - Columns: `store_id`, `product_id`, `user_id`, `qty INT CHECK (qty > 0)`, `status TEXT`, `order_id TEXT`, `expires_at TIMESTAMPTZ`
  - Partial index: `reservation_expiry ON (expires_at) WHERE status='HELD'`
- **`inventory.outbox`** — transactional event outbox
  - Columns: `id BIGSERIAL PRIMARY KEY`, `stream TEXT`, `body JSONB`, `published_at TIMESTAMPTZ`
  - Partial index: `outbox_pending_inventory ON (id) WHERE published_at IS NULL`

#### `checkout` schema ([internal/checkout/checkout.go](internal/checkout/checkout.go))
- **`checkout.orders`** — crash-safe saga state machine
  - Primary key: `id TEXT`
  - Unique constraints: `UNIQUE(user_id, idem_key)` and `UNIQUE(user_id, reservation_id)` (strict idempotency)
  - Columns: `user_id`, `reservation_id`, `idem_key`, `status TEXT DEFAULT 'CREATED'`, `reason TEXT`, `correlation_id TEXT`, `payment_deadline TIMESTAMPTZ`, `next_attempt_at TIMESTAMPTZ`
  - Partial index: `orders_due ON (next_attempt_at) WHERE status NOT IN ('CONFIRMED','CANCELLED','REFUNDED')`
- **`checkout.webhook_seen`** — payment webhook deduplication (`event_id TEXT PRIMARY KEY`)
- **`checkout.outbox`** — transactional outbox (same layout as `inventory.outbox`)

### Redis 7 (`appendonly yes`)

| Key / Stream | Purpose |
| :--- | :--- |
| `rl:<user_id>` | Per-user token bucket hash (`n`, `t`), 60s TTL |
| `wr:{[store,product]}` | Per-SKU FIFO waiting room (`seq`, `adm`, `t`), 600s TTL |
| `wr:{[store,product]}:<user>` | User ticket inside waiting room, 60s TTL |
| `rm:{<store>}:products` | Catalog read model hash (`product_id` → JSON) |
| `rm:{<store>}:versions` | Monotonic version guard per product for idempotent projection |
| `notified:<event_id>` | Notification deduplication key (24h TTL) |
| `inventory.events` | Redis Stream for `stock.changed` events (consumed by `catalog`) |
| `order.events` | Redis Stream for `order.*` lifecycle events (consumed by `notifier`) |
| `events.dlq` | Dead-letter stream after 5 failed consumer delivery attempts |

---

## 3. Core Flows & Invariants

### Zero-Oversell Invariant
```text
available + held + confirmed = initial   AND   available >= 0
```
Reserves execute in a **single SQL CTE** (`upd` → `ins` → `ob`): conditional `UPDATE ... WHERE available >= qty`, `INSERT` reservation, and `INSERT` outbox event commit atomically under one row lock and one round trip. Because the primary key is `(store_id, product_id)`, contention is isolated per store+product.

### Non-Blocking Order Saga
```text
CREATED -> PENDING_PAYMENT -> PAID -> CONFIRMED
   |              |            `----> REFUNDING -> REFUNDED   (late payment / lost stock)
   `--------------`-> CANCELLING -> CANCELLED                  (payment failed / timeout)
```
`POST /api/checkout` persists `CREATED` with `next_attempt_at=now()` via `INSERT ... RETURNING` and returns immediately. A background saga runner (`64` workers every `100ms`, `LIMIT 500`, `FOR UPDATE SKIP LOCKED`) handles `inventory /hold`, `payment /charges`, confirmations, cancellations, and refunds safely across restarts and replicas.

### Transactional Outbox & CQRS Read Model
- Every state change writes its event to `<schema>.outbox` in the **same SQL transaction** (no dual-write bug).
- An advisory-lock-guarded relay (`pg_try_advisory_xact_lock`) publishes rows in commit order per SKU every `50ms` to Redis Streams.
- `catalog` consumes `inventory.events` via a version-checked Lua script (`new_version > current_version`) and serves reads from Redis + a `500ms` local `sync.Map` cache. It never calls `inventory` or Postgres.
- Full recovery commands: `gateway replay` (rebuilds catalog read model) and `gateway dlq-replay` (re-drives dead letters).

### Layered Spike Protection
1. Per-user Redis token bucket (`RATE_RPS=20`, `RATE_BURST=40`)
2. Per-SKU Redis FIFO waiting room (`ADMIT_RPS=500`, `ADMIT_BURST=1000`) → `429` + `Retry-After`
3. Gateway bulkhead (`MAX_INFLIGHT=256`, `SHED_WAIT_MS=100`) → fast `429`
4. Inventory per-SKU concurrency gate (`RESERVE_PER_SKU=4`, `GATE_WAIT_MS=100`) → prevents lock thrashing

---

## 4. Key Trade-Offs

| Decision | Benefit | Trade-Off / Mitigation |
| :--- | :--- | :--- |
| **PostgreSQL for stock (not Redis)** | Strong ACID durability, `CHECK (available >= 0)`, single-transaction outbox | Lower raw single-row TPS than in-memory counters; mitigated by per-SKU gating (`RESERVE_PER_SKU`), single-CTE reserve, and optional `RESERVE_ASYNC_COMMIT`. |
| **Redis Streams (vs Kafka / RabbitMQ)** | Already in stack (only 2 direct deps in `go.mod`), sub-ms latency, consumer groups, `XAutoClaim`, replay, DLQ | Streams live in RAM; for multi-TB retention or high fan-out analytics, swap `internal/events/events.go` to Kafka (isolated behind the outbox). |
| **Async `POST /api/checkout` handoff** | Eliminated `23.8%–33%` checkout `503` timeouts and `11,114` saga failures under `3,000 RPS` multi-SKU load | Callers receive `CREATED` and poll `GET /api/orders/{id}` for terminal state. Queue must drain within `PAYMENT_TIMEOUT_S`. |
| **`RESERVE_ASYNC_COMMIT=true` (optional)** | Avoids WAL flush stall on reserve only | Hard Postgres crash can lose ~0.5s of uncommitted reserves atomically (no oversell, no double charge); confirm/release stay durable. |
| **Fast shedding (`SHED_WAIT_MS=100`, `GATE_WAIT_MS=100`)** | Dropped single-SKU `p95` from `1.75s` → `152.5ms` (`4.07ms` when sold out) | Short bursts may get `429` while stock remains (clients retry; never oversells). |
| **Single Postgres & Redis (no HA)** | Simple local/VM deployment | Outbox tables and Redis Streams are not auto-trimmed; production would add trimming, Postgres HA, and store-level sharding. |
