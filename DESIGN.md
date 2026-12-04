# Design Document: Omnichannel Inventory Reservation & Allocation Engine (P1)

## 1. Problem & The Hard Core

During a flash sale across 5 warehouses and 200 stores (205 fulfilment nodes) with 50 scarce SKUs, naive inventory services fail in four places:
1. **Cross-replica oversell under hot-SKU contention** without locking the entire inventory table.
2. **Payment uncertainty** (timeouts where the gateway may or may not have charged the card) causing either double charges, lost orders, or leaked holds.
3. **Shipment fragmentation** from greedy nearest-node-per-line allocation, violating the minimum-shipments-first objective and safety-stock boundaries.
4. **Mid-saga process crashes (`kill -9`)** leaving stock permanently locked in `reserved`, and **concurrent idempotent retries** racing against in-flight executions.

---

## 2. System Architecture

```mermaid
flowchart LR
    Client["Load Harness / Clients"] --> LB["Nginx Load Balancer (:8000)"]
    LB --> API1["API Replica 1 (api-1)\nFastAPI + Saga + Expiry/Reconcile Workers"]
    LB --> API2["API Replica 2 (api-2)\nFastAPI + Saga + Expiry/Reconcile Workers"]
    API1 --> PG[("PostgreSQL 16\nACID Sharded Inventory + Saga Outbox + Idempotency")]
    API2 --> PG
    API1 --> PAY["Mock Payment Service\n(15% decline, 5% timeout/unknown)"]
    API2 --> PAY
```

Every API replica is **stateless** and hosts identical async background loops coordinated solely through PostgreSQL row leases (`FOR UPDATE SKIP LOCKED`), so either replica can be killed with `SIGKILL` at any point without losing state or leaking reservations.

---

## 3. Data Model

- **`nodes`** (`node_id PK`, `node_type` `WAREHOUSE|STORE`, `lat`, `lon`): 5 warehouses + 200 stores.
- **`inventory_nodes`** (`(sku_id, node_id) PK`, `on_hand_initial`, `safety_stock`, `initial_sellable`, `shard_count`):
  - Enforces `initial_sellable = GREATEST(0, on_hand_initial - safety_stock)`. Online orders never touch `safety_stock`.
- **`inventory_shards`** (`(sku_id, node_id, shard_id) PK`, `initial_sellable`, `available`, `reserved`, `sold`):
  - Hot SKUs split stock across $K$ shards (e.g. $K=16$); normal SKUs use $K=1..4$.
  - DB `CHECK` constraint enforces **`available >= 0 AND reserved >= 0 AND sold >= 0 AND available + reserved + sold = initial_sellable`** on every single shard row.
- **`reservations`** (`id PK`, `status`, `expires_at`, `customer_lat`, `customer_lon`, `created_at`):
  - States: `ACTIVE -> CHECKOUT_IN_PROGRESS -> CONSUMED | RELEASED`, or `ACTIVE -> EXPIRED`.
- **`reservation_lines`** (`id PK`, `reservation_id FK`, `sku_id`, `node_id`, `shard_id`, `qty`):
  - Records the exact `shard_id` each unit came from so release/confirm always targets the exact origin shard.
- **`orders`** (`id PK`, `reservation_id`, `status`, `amount_cents`, `payment_idempotency_key`, `payment_tx_id`, `lease_owner`, `lease_expires_at`, `next_reconcile_at`, `reconcile_attempts`, `allocation_explanation JSONB`, `version`):
  - Saga states: `PAYMENT_PENDING -> PAYMENT_SUCCEEDED -> CONFIRMED`, or `PAYMENT_PENDING -> PAYMENT_UNKNOWN -> (CONFIRMED | PAYMENT_DECLINED)`, or `PAYMENT_PENDING -> PAYMENT_DECLINED`.
- **`allocations`** (`id PK`, `order_id FK`, `sku_id`, `node_id`, `shard_id`, `qty`, `distance_km`): final committed node assignments.
- **`idempotency_keys`** (`(idempotency_key, method, path) PK`, `request_hash`, `status` `IN_PROGRESS|COMPLETED`, `order_id`, `status_code`, `response_body JSONB`, `lease_owner`, `lease_expires_at`).

---

## 4. Consistency Model & Concurrency Control

- **Strict Serializability per inventory shard in PostgreSQL**: We intentionally chose PostgreSQL ACID row locks over Redis-only counters to avoid cache-DB dual-write divergence and split-brain during `kill -9`.
- **No global table lock**: Locks apply only to the selected `(sku_id, node_id, shard_id)` rows.
- **Deadlock freedom**: Whenever multiple rows are updated or locked (`reserve`, `release`, `confirm`, `rebalance`), targets are sorted in canonical `(sku_id, node_id, shard_id)` order. Reservation header locks (`reservations`) are always acquired before `inventory_shards`.
- **Hot-SKU Sharded Fast Path + Deterministic Split Fallback**:
  1. Fast path probes a pseudo-random shard $s \in [0, K-1]$ with a single atomic `UPDATE ... WHERE available >= qty`.
  2. If that single shard has `< qty`, fallback locks all shards of `(sku_id, node_id)` in ascending `shard_id` order (`FOR UPDATE`) and deducts across shards if `SUM(available) >= qty`.
  3. If a concurrent buyer exhausted the planned node between planning and commit, the allocator re-plans against fresh availability (up to 5 retries) before returning `409 OUT_OF_STOCK`.
- **Idempotency with In-Flight Coalescing**:
  - First writer inserts `(key, IN_PROGRESS, lease_expires_at)`.
  - Concurrent duplicate checks `request_hash` (returning `422` on mismatch), then polls until `COMPLETED` (or reclaims the row if `lease_expires_at` expires with `order_id IS NULL` due to a replica crash).
  - Terminal responses (`201`, `202`, `402`, `409`) are persisted verbatim so replays return the exact original status code and JSON body without creating new orders.

---

## 5. Checkout Saga, Payment "Unknown", & Crash Recovery

1. **Step 1 — Reserve / Confirm Hold (DB Tx 1)**: Atomically reserve (or transition `ACTIVE -> CHECKOUT_IN_PROGRESS`) and persist `orders` row in `PAYMENT_PENDING` with a stable `payment_idempotency_key`, `lease_owner`, and `lease_expires_at`. **No DB locks are held during the payment HTTP call.**
2. **Step 2 — External Payment Call**: Calls `POST /charges` with `payment_idempotency_key`.
   - `CHARGED` -> DB Tx 2 transitions to `PAYMENT_SUCCEEDED` -> Step 3.
   - `DECLINED` -> DB Tx 2b compensates (`reserved -> available` on exact shards), sets `PAYMENT_DECLINED` (`402`).
   - Timeout / 5xx -> DB Tx 2c sets `PAYMENT_UNKNOWN` (`202 Accepted`), keeping stock `reserved` (neither released nor confirmed) and scheduling async reconciliation.
3. **Step 3 — Fulfilment Allocation & Confirmation (DB Tx 3)**:
   - Re-evaluates the set-cover optimizer against `current_available + order_reserved` to see if consolidating onto fewer/closer nodes is now possible. If strictly better, atomically swaps; otherwise converts the already-guaranteed `reserved` shards to `sold`, records `allocations` + `allocation_explanation`, sets `CONFIRMED` (`201 Created`).
4. **Background Workers (running on all replicas via `FOR UPDATE SKIP LOCKED`)**:
   - **Expiry Reaper** (every 1s): expires `ACTIVE` reservations where `expires_at <= NOW()`, restoring `reserved -> available` without any external API call.
   - **Payment Reconciler**: polls `GET /charges/{payment_idempotency_key}` with exponential backoff for `PAYMENT_UNKNOWN` orders; drives them to Step 3 (`CHARGED`) or compensation (`NOT_CHARGED`).
   - **Crash Recovery**: claims any `PAYMENT_PENDING` or `PAYMENT_SUCCEEDED` saga whose `lease_expires_at < NOW()`:
     - Crashed at `PAYMENT_SUCCEEDED` -> completes Step 3 (`CONFIRMED`) and populates `idempotency_keys`.
     - Crashed at `PAYMENT_PENDING` -> queries `GET /charges/{payment_idempotency_key}`; if `CHARGED`, completes Step 3; if `NOT_FOUND` or `DECLINED`, compensates (`reserved -> available`) and marks terminal failed state so no stock leaks forever.

---

## 6. Allocation Optimization & Cost Bound

- **Objective**: Lexicographic `(minimize distinct shipment nodes, tie-break minimize sum of node distances)`.
- **Why Greedy Fails**: Nearest-node-per-line splits `(1xA, 1xB at W1@10km) + (1xC at S7@5km) = 2 shipments` when `W2@40km` has `{A,B,C}` (`1 shipment`). Pure max-coverage greedy also fails classic weighted set-cover cases.
- **Solver (Bounded Branch-and-Bound Set Cover)**:
  1. Single-node fast path ($O(N \cdot m)$): picks minimum-distance node covering 100% of cart lines if one exists.
  2. Warm-start upper bound from both greedy heuristics.
  3. Exact Branch-and-Bound with Minimum-Remaining-Values (MRV) SKU branching, lower-bound count/distance pruning, and dominance elimination. Because opening a node pays its shipment & distance cost once, taking `min(remaining_qty, avail)` per opened node is provably optimal and avoids integer-splitting blowup.
  4. **Search Cost Bound**: capped at `5,000` search nodes / `20 ms` CPU budget per order, returning `OPTIMAL` or `BOUNDED_BEST` with full node-by-node rejection reasons for `GET /orders/{id}/allocation-explanation`.

---

## 7. Failure Modes Summary

| Failure Mode | Detection | Recovery / Mitigation |
| :--- | :--- | :--- |
| Replica `kill -9` during payment | Expired `lease_expires_at` on `PAYMENT_PENDING` | Surviving replica queries provider with `payment_idempotency_key`; confirms or compensates |
| Replica `kill -9` after payment before allocation | Expired `lease_expires_at` on `PAYMENT_SUCCEEDED` | Surviving replica completes Step 3 (`reserved -> sold`, `CONFIRMED`) & writes idempotency result |
| Payment gateway timeout | HTTP timeout / 5xx | Order enters `PAYMENT_UNKNOWN`; stock stays `reserved`; reconciler resolves via `GET /charges/{key}` |
| Abandoned cart hold | `reservations.expires_at <= NOW()` | Background reaper via `FOR UPDATE SKIP LOCKED` returns `reserved -> available` within 1s |
| Concurrent idempotent retry | `idempotency_keys` PK conflict | Coalescing wait polls until `COMPLETED` (or steals expired pre-saga lease) |
| Multi-SKU deadlock risk | N/A (prevented structurally) | Total lock order `(sku_id, node_id, shard_id)`; reservation rows always locked before shards |

---

## 8. Deliberate Scope Cuts & Remaining Risks

- **No cross-region multi-primary database**: Single PostgreSQL primary provides linearizable stock without distributed 2PC latency. *Remaining risk*: Postgres primary becomes a single SPOF unless paired with synchronous standby failover (Patroni/RDS Multi-AZ).
- **Static shard count per SKU/node at seed time**: Dynamic auto-resharding during a flash sale was omitted to avoid online shard-rebalance migration complexity; an unexpected non-hot SKU becoming viral uses `K=4` instead of `K=16`.
- **Single-order allocation optimization (no batch wave optimization)**: Optimizing per-order sequentially rather than batching 100 orders in an MILP solver keeps checkout p95 under tens of milliseconds, at the cost of global cross-order optimality.
- **No external message broker (Kafka/RabbitMQ)**: Using PostgreSQL as an outbox/saga queue keeps deployment simple and transactions atomic with inventory updates; high-scale >20k TPS would eventually offload polling workers to LISTEN/NOTIFY or partitioned queues.
