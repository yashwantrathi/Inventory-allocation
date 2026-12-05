# Design Document: Omnichannel Inventory Reservation & Allocation Engine

Detailed state/sequence diagrams, `SKIP LOCKED`/deadlock analysis, and extended "Why Not X?" trade-offs live in [docs/DESIGN_DETAIL.md](./docs/DESIGN_DETAIL.md). Pre-rendered diagrams and the 2-page PDF summary are provided in [DESIGN.pdf](./DESIGN.pdf).

---

## 1. Problem, Assumptions & Invariants

During a flash sale across 5 warehouses and 200 stores (`205` nodes, `50` SKUs), online checkout must guarantee zero overselling, zero double charges, minimum split shipments, and crash safety across `kill -9` restarts.
- **Assumptions**: Single PostgreSQL 16 primary provides strict serializability per shard row (`synchronous_commit=on`); API replicas are stateless; the external payment service respects `payment_idempotency_key` (`pay-{order_id}`) and exposes `GET /charges/{payment_key}`.
- **Hard Invariants (enforced in DB constraints & verified post-test)**:
  - `available >= 0`, `reserved >= 0`, `sold >= 0`, and **`available + reserved + sold = initial_sellable`** per `(sku_id, node_id, shard_id)`.
  - **`initial_sellable = GREATEST(0, on_hand_initial - safety_stock)`**: safety stock is excluded from online pools at seed time.
  - **`1 CONFIRMED order == 1 CHARGED payment_key == committed allocations == requested_items`**; declined/failed/expired reservations release stock (`reserved == 0`).

---

## 2. System Component Architecture

```mermaid
flowchart LR
    Client["Clients / Load Harness"] --> LB["Nginx LB (:8000)\nmax_fails=3, failover=non_idempotent"]
    LB --> API1["API Replica 1 (api-1)\nFastAPI + Saga + Async Workers"]
    LB --> API2["API Replica 2 (api-2)\nFastAPI + Saga + Async Workers"]
    API1 --> PG[("PostgreSQL 16\nACID Sharded Counters + Outbox Leases + Idempotency")]
    API2 --> PG
    API1 --> PAY["Payment Service (:8090)\nIdempotent POST/GET /charges"]
    API2 --> PAY
```

---

## 3. Data Model (`db/schema.sql`)

| Table | Key Columns & Purpose |
| :--- | :--- |
| `nodes` | `node_id PK`, `node_type` (`WAREHOUSE` / `STORE`), `lat`, `lon` |
| `inventory_nodes` | `(sku_id, node_id) PK`, `on_hand_initial`, `safety_stock`, `initial_sellable` (`CHECK >= 0 & = on_hand - safety`), `shard_count` |
| `inventory_shards` | `(sku_id, node_id, shard_id) PK`, `available`, `reserved`, `sold`, `CHECK (available + reserved + sold = initial_sellable)` |
| `reservations` | `id PK`, `status` (`ACTIVE` / `CHECKOUT_IN_PROGRESS` / `CONSUMED` / `RELEASED` / `EXPIRED`), `expires_at` (indexed `WHERE status='ACTIVE'`) |
| `reservation_lines` | `id PK`, `reservation_id FK`, `(sku_id, node_id, shard_id)`, `qty` — tracks exact origin shards |
| `orders` | `id PK`, `reservation_id UNIQUE`, `status`, `payment_idempotency_key UNIQUE`, `lease_owner`, `lease_expires_at`, `reconcile_attempts`, `next_reconcile_at`, `requested_items`, `allocation_explanation` |
| `allocations` | `id PK`, `(order_id, sku_id, node_id, shard_id) UNIQUE`, `qty`, `distance_km` |
| `idempotency_keys` | `(idempotency_key, method, path) PK`, `request_hash`, `status` (`IN_PROGRESS` / `COMPLETED`), `order_id`, `status_code`, `response_body`, `lease_expires_at` |

---

## 4. Consistency Model & Sharded Locking Strategy

- **Deliberate Choice**: PostgreSQL ACID row locks over Redis/Lua counters (avoids cache-DB split-brain on `kill -9`) and lease-fenced 3-phase Saga over XA/2PC (zero DB locks held during payment HTTP I/O).
- **Lock Hierarchy**: Strictly `orders -> reservations -> inventory_shards` (and `orders -> idempotency_keys` on dangling key backfill). Every multi-shard acquisition/release/confirm/rebalance pre-locks in canonical codepoint order (`COLLATE "C"` ascending `(sku_id, node_id, shard_id)`).
- **Hot-SKU Contention & `SKIP LOCKED`**: Hot items partition across `K=16` shards. Reservation probes random shard `s`, falls back to single unlocked `FOR UPDATE SKIP LOCKED LIMIT 1`, then multi-shard `SKIP LOCKED` (`attempts 0..2`) to avoid convoys; late retries (`>=3`) verify committed `SUM(available)` and use blocking `FOR UPDATE` plus bounded re-planning so locked shards never trigger false `409 OUT_OF_STOCK`. Residual `40P01` deadlocks retry via `run_tx_with_deadlock_retry`.
- **Allocation Optimizer**: Bounded Branch-and-Bound (`5,000` nodes / `20 ms` budget) with sound dominance pruning minimizes `(distinct shipments, total Haversine distance)`; Step 3 atomically consolidates splits inside a `SAVEPOINT` if held stock frees up before confirmation.

---

## 5. Failure Modes & Handling Matrix

| Failure Mode | Detection | Recovery & Invariant Preservation |
| :--- | :--- | :--- |
| **Abandoned cart hold (`300s` default TTL)** | `reservations.expires_at <= NOW()` | Background `expiry_reaper` (`SKIP LOCKED`, 1 s) restores `reserved -> available` without API calls. |
| **Replica `kill -9` pre-gateway (`PAYMENT_PENDING`)** | `lease_expires_at < NOW()` + `GET /charges` `404` | Surviving replica compensates `reserved -> available` and marks `FAILED` (`503`). |
| **Replica `kill -9` post-charge (`PAYMENT_PENDING`/`SUCCEEDED`)** | `lease_expires_at < NOW()` + `CHARGED` (or `SUCCEEDED`) | Surviving replica skips duplicate charge, finalizes Step 3 `CONFIRMED` (`201`), backfills `idempotency_keys`. |
| **Gateway timeout / `503` / `PENDING` (`PAYMENT_UNKNOWN`)** | Timeout (`1.5 s`), `5xx`, or `PENDING` response | Returns `202 PAYMENT_UNKNOWN` **retaining `reserved` stock**; never compensates unverified. Reconciler confirms on `CHARGED`, compensates only on explicit `DECLINED`/`NOT_CHARGED`/`404`. Past `max_reconcile_attempts=30`, flags `unverified_manual_review:*` and slow-polls every `60 s`. |
| **Crash during TX3 commit or idempotency write** | Uncommitted TX3 aborts OR `ik.lease_expires_at < NOW()` | TX3 rollback recovers from `PAYMENT_SUCCEEDED`; expired `IN_PROGRESS` `idempotency_keys` on terminal orders backfill `COMPLETED` so duplicate waiters return `201`. |
| **Stale lease wakeup after peer recovery** | Pre-payment lease check & `status` guard `FOR UPDATE` | Awoken replica observes terminal status / stolen lease and returns existing outcome (`0` double charges/`500`s). |

---

## 6. Deliberately Left Out & Known Limits

- **Single PostgreSQL primary**: Chosen for linearizable single-node constraints; no Patroni/Multi-AZ failover HA in scope.
- **No operator override UI for stuck `PAYMENT_UNKNOWN`**: After `30` unverified retries, manual-review holds keep stock `reserved` under `60 s` slow-polling until acquirer settlement recovers.
- **Static seed-time shard counts (`K`)**: No dynamic online shard splitting if an unexpected SKU spikes mid-sale.
- **Per-order sequential optimization**: Trades global cross-order wave batching for `< 1 ms` checkout optimization latency.
- **Polling workers (`1 s` / `40 ms`)**: Simpler stateless coordination via PostgreSQL row locks instead of `LISTEN/NOTIFY` or Kafka brokers.
