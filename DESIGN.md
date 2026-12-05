# Design Document: Omnichannel Inventory Reservation & Allocation Engine (P1)

## 1. Problem & The Hard Core

During a flash sale across 5 warehouses and 200 stores (205 fulfilment nodes) with 50 scarce SKUs, naive inventory services fail in four places:
1. **Cross-replica oversell under hot-SKU contention** without locking the entire inventory table.
2. **Payment uncertainty** (timeouts or replica crashes during payment) causing either double charges, false declines, lost orders, or leaked holds.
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

## 3. Data Model (`db/schema.sql`)

- **`nodes`** (`node_id PK`, `node_type` `WAREHOUSE|STORE`, `lat`, `lon`): 5 warehouses + 200 stores.
- **`inventory_nodes`** (`(sku_id, node_id) PK`, `on_hand_initial`, `safety_stock`, `initial_sellable`, `shard_count`):
  - Enforces `initial_sellable = GREATEST(0, on_hand_initial - safety_stock)`. Online orders never touch `safety_stock`.
- **`inventory_shards`** (`(sku_id, node_id, shard_id) PK`, `initial_sellable`, `available`, `reserved`, `sold`):
  - Hot SKUs split stock across $K$ shards (e.g. $K=16$); normal SKUs use $K=1..4$.
  - DB `CHECK` constraint enforces **`available >= 0 AND reserved >= 0 AND sold >= 0 AND available + reserved + sold = initial_sellable`** on every single shard row.
- **`reservations`** (`id PK`, `status`, `customer_lat`, `customer_lon`, `expires_at`, `created_at`, `updated_at`):
  - States: `ACTIVE -> CHECKOUT_IN_PROGRESS -> CONSUMED | RELEASED`, or `ACTIVE -> EXPIRED`.
- **`reservation_lines`** (`id PK`, `reservation_id FK`, `sku_id`, `node_id`, `shard_id`, `qty`):
  - Records the exact `shard_id` each unit came from so release/confirm always targets the exact origin shard (and is atomically updated inside the Step 3 `SAVEPOINT` if consolidation swaps nodes).
- **`orders`** (`id PK`, `reservation_id UNIQUE`, `status`, `amount_cents`, `card_token`, `customer_lat`, `customer_lon`, `requested_items JSONB`, `payment_idempotency_key UNIQUE`, `payment_tx_id`, `payment_error`, `lease_owner`, `lease_expires_at`, `next_reconcile_at`, `reconcile_attempts`, `allocation_explanation JSONB`, `idempotency_key`, `idempotency_method`, `idempotency_path`, `created_at`, `updated_at`):
  - Saga states: `PAYMENT_PENDING -> PAYMENT_SUCCEEDED -> CONFIRMED`, `PAYMENT_PENDING -> PAYMENT_UNKNOWN -> (CONFIRMED | PAYMENT_DECLINED | FAILED)`, `PAYMENT_PENDING -> PAYMENT_DECLINED`, or `PAYMENT_PENDING -> FAILED`.
- **`allocations`** (`id PK`, `order_id FK`, `sku_id`, `node_id`, `shard_id`, `qty`, `distance_km`): final committed node assignments.
- **`idempotency_keys`** (`(idempotency_key, method, path) PK`, `request_hash`, `status` `IN_PROGRESS|COMPLETED`, `order_id`, `status_code`, `response_body JSONB`, `lease_owner`, `lease_expires_at`, `created_at`, `updated_at`).

---

## 4. Consistency Model & Concurrency Control

- **Strict Serializability per inventory shard in PostgreSQL**: We chose PostgreSQL ACID row locks over Redis-only counters to avoid cache-DB dual-write divergence and split-brain during `kill -9`.
- **No global table lock**: Locks apply only to the selected `(sku_id, node_id, shard_id)` rows.
- **Deadlock freedom**: Lock hierarchy is strictly `orders -> reservations -> inventory_shards`, and all shard acquisitions (`reserve`, `release`, `confirm`, and Step 3 rebalance pre-locking of `old_pairs | new_pairs`) sort targets in canonical codepoint (`COLLATE "C"`) `(sku_id, node_id, shard_id)` ascending order. In Step 3, explanation metadata is built before acquiring shard row locks to minimize lock duration, and `run_tx_with_deadlock_retry` provides bounded retry protection against PostgreSQL `40P01` tuple-queue races.

### Lock Acquisition Hierarchy

```mermaid
flowchart TD
    L1["1. orders row lock (SELECT ... FOR UPDATE)\nSaga state transitions, compensation, Step 3 finalize"] --> L2["2. reservations row lock (SELECT ... FOR UPDATE / SKIP LOCKED)\nCheckout lock, release, expiry reaper, compensate, confirm"]
    L2 --> L3["3. inventory_shards row locks\nStrictly canonical ascending (sku_id, node_id, shard_id)"]
    L3 --> L3A["Fast Path: single random shard UPDATE\nWHERE available >= qty (sorted by sku_id, node_id)"]
    L3 --> L3B["Fallback / Release / Confirm:\nSELECT ... ORDER BY shard_id ASC FOR UPDATE"]
    L3 --> L3C["Step 3 SAVEPOINT Rebalance:\nPre-lock sorted(old_pairs | new_pairs) x shard_id ASC"]
```
- **Hot-SKU Sharded Fast Path + Deterministic Split Fallback**:
  1. Fast path probes a pseudo-random shard $s \in [0, K-1]$ with a single atomic `UPDATE ... WHERE available >= qty`.
  2. Fast path 2 (when $K > 1$) atomically claims any unlocked shard with `available >= qty` via `FOR UPDATE SKIP LOCKED` (`LIMIT 1`), avoiding lock convoys on depleted shards.
  3. If no single unlocked shard has `>= qty`, fallback locks positive-stock shards of `(sku_id, node_id)` (`available > 0`) in ascending `shard_id` order (`FOR UPDATE`) and deducts across shards if `SUM(available) >= qty`.
  4. If a concurrent buyer exhausted the planned node between planning and commit, the allocator re-plans against fresh availability (up to 5 retries) before returning `409 OUT_OF_STOCK`.
- **Idempotency with In-Flight Coalescing**:
  - Every write endpoint (`POST /reservations`, `DELETE /reservations/{id}`, `POST /checkout`) requires `Idempotency-Key`.
  - First writer inserts `(key, IN_PROGRESS, lease_expires_at)`. Concurrent duplicates check `request_hash` (`422` on mismatch), then poll every `40 ms` up to `25 s` until `COMPLETED` (or reclaim the row if `lease_expires_at` expires with `order_id IS NULL`).
  - Terminal responses (`201`, `202`, `402`, `409`, `503`) are persisted verbatim so replays return identical status codes and JSON bodies.

---

## 5. Checkout Saga, Payment "Unknown", & Crash Recovery

1. **Step 1 — Reserve / Confirm Hold (DB Tx 1)**: Atomically reserve (or transition `ACTIVE -> CHECKOUT_IN_PROGRESS`) and persist `orders` in `PAYMENT_PENDING` with `payment_idempotency_key`, `lease_owner`, and `lease_expires_at`. **No DB locks are held during the payment HTTP call.**
2. **Step 2 — External Payment Call**: Calls `POST /charges` with `payment_idempotency_key`. Every post-payment transition locks `orders FOR UPDATE` and checks current `status` so a stalled replica cannot overwrite a recovery decision (`CONFIRMED`/`FAILED`/`PAYMENT_DECLINED`).
   - `CHARGED` -> DB Tx 2 transitions to `PAYMENT_SUCCEEDED` -> Step 3.
   - `DECLINED` -> DB Tx 2b runs idempotent compensation (`reserved -> available` on exact shards), sets `PAYMENT_DECLINED` (`402`).
   - Timeout / 5xx -> DB Tx 2c sets `PAYMENT_UNKNOWN` (`202 Accepted`), keeping stock `reserved` and scheduling async reconciliation.
3. **Step 3 — Fulfilment Allocation & Confirmation (DB Tx 3)**:
   - Re-evaluates the set-cover optimizer against `current_available + order_reserved` when split across $>1$ node. If a strictly better plan exists, atomically swaps inside a `SAVEPOINT` (updating `reservation_lines` too) after pre-locking all involved pairs canonically; otherwise converts the guaranteed `reserved` shards to `sold`, records `allocations` + `allocation_explanation`, and sets `CONFIRMED` (`201 Created`).
4. **Background Workers (running on all replicas via `FOR UPDATE SKIP LOCKED`)**:
   - **Expiry Reaper** (every 1 s): expires `ACTIVE` reservations where `expires_at <= NOW()`, restoring `reserved -> available` without any API call.
   - **Payment Reconciler** (every 1 s): polls `GET /charges/{payment_idempotency_key}` with bounded backoff for `PAYMENT_UNKNOWN` orders; confirms on `CHARGED`, compensates `PAYMENT_DECLINED` on explicit `DECLINED`/`NOT_CHARGED`, compensates `FAILED` on `404 NOT_FOUND`, and retains `PAYMENT_UNKNOWN` across `PENDING`/`UNREACHABLE` responses. If `reconcile_attempts >= max_reconcile_attempts` (`30`) and payment status remains unverified (`PENDING`/`UNREACHABLE`), the reconciler **never claims failure or releases stock unverified**—it flags `unverified_manual_review:*` and slows polling to every `60 s` while retaining the `reserved` hold until the gateway recovers or an operator intervenes.
   - **Crash Recovery** (every 1 s): claims `PAYMENT_PENDING` / `PAYMENT_SUCCEEDED` sagas with `lease_expires_at < NOW()`:
     - `PAYMENT_SUCCEEDED` -> completes Step 3 (`CONFIRMED`) and resolves `idempotency_keys`.
     - `PAYMENT_PENDING` -> queries `GET /charges/{payment_idempotency_key}`: `CHARGED` completes Step 3 (`CONFIRMED`); explicit `DECLINED`/`NOT_CHARGED` compensates as `PAYMENT_DECLINED`; `404 NOT_FOUND` (crashed before gateway received charge) compensates as `FAILED`; `PENDING`/`UNREACHABLE` transitions to `PAYMENT_UNKNOWN` keeping stock `reserved` (never treating an unreachable gateway as a decline).

### Saga State Machine

```mermaid
stateDiagram-v2
    [*] --> PAYMENT_PENDING: "Step 1 Tx1: reserve or lock ACTIVE hold + lease"
    PAYMENT_PENDING --> PAYMENT_SUCCEEDED: "CHARGED (Step 2 / Recovery)"
    PAYMENT_PENDING --> PAYMENT_DECLINED: "DECLINED / NOT_CHARGED -> release stock (402)"
    PAYMENT_PENDING --> FAILED: "Lease expired + gateway 404 -> release stock (503)"
    PAYMENT_PENDING --> PAYMENT_UNKNOWN: "Timeout / 5xx / PENDING / UNREACHABLE -> keep stock held (202)"
    PAYMENT_UNKNOWN --> PAYMENT_SUCCEEDED: "Reconcile CHARGED"
    PAYMENT_UNKNOWN --> PAYMENT_DECLINED: "Reconcile DECLINED / NOT_CHARGED -> release stock"
    PAYMENT_UNKNOWN --> FAILED: "Reconcile 404 NOT_FOUND -> release stock"
    PAYMENT_UNKNOWN --> PAYMENT_UNKNOWN: "PENDING / UNREACHABLE -> backoff; >=30 attempts: unverified_manual_review + 60s slow-poll"
    PAYMENT_SUCCEEDED --> CONFIRMED: "Step 3 Tx3 / Recovery: reserved -> sold (201)"
    CONFIRMED --> [*]
    PAYMENT_DECLINED --> [*]
    FAILED --> [*]
```

### Checkout, Crash Recovery, & Idempotency Coalescing Sequence

```mermaid
sequenceDiagram
    participant C as Client
    participant LB as Nginx LB
    participant A1 as API Replica 1
    participant PG as PostgreSQL 16
    participant PAY as Payment Gateway
    participant A2 as API Replica 2

    C->>LB: POST /checkout (Idempotency-Key: K)
    LB->>A1: Forward request
    A1->>PG: Tx1: INSERT idempotency(IN_PROGRESS), reserve shards, INSERT order(PAYMENT_PENDING, lease=5s)
    PG-->>A1: Committed (no DB locks held now)

    par Concurrent duplicate retry
        C->>LB: POST /checkout (Idempotency-Key: K)
        LB->>A2: Forward duplicate
        A2->>PG: Poll idempotency_keys every 40ms
    and External payment attempt
        A1->>PAY: POST /charges (payment_key)
    end

    alt Happy path (CHARGED)
        PAY-->>A1: 200 CHARGED
        A1->>PG: Tx2.5: UPDATE order -> PAYMENT_SUCCEEDED (if PAYMENT_PENDING)
        A1->>PG: Tx3: reserved -> sold, order -> CONFIRMED, idempotency -> COMPLETED (201)
        A1-->>LB: 201 CONFIRMED
        A2->>PG: Read COMPLETED (201)
        A2-->>LB: 201 CONFIRMED (identical payload)
    else Timeout / 5xx (PAYMENT_UNKNOWN)
        PAY-->>A1: Timeout (>1.5s) / 5xx
        A1->>PG: Tx2c: order -> PAYMENT_UNKNOWN, idempotency -> COMPLETED (202), keep reserved
        A1-->>LB: 202 PAYMENT_UNKNOWN
        A2->>PG: Reconciler polls GET /charges/payment_key -> CHARGED / NOT_CHARGED
        A2->>PG: Confirm (reserved -> sold) or Compensate (reserved -> available)
    else Replica 1 SIGKILL mid-saga
        Note over A1: SIGKILL before Step 3 completes
        Note over LB,A2: Nginx retries socket error or A2 polls idempotency_keys
        A2->>PG: Crash Recovery claims expired lease (FOR UPDATE SKIP LOCKED)
        A2->>PAY: GET /charges/payment_key (if PAYMENT_PENDING)
        A2->>PG: Finalize CONFIRMED / FAILED / PAYMENT_DECLINED / PAYMENT_UNKNOWN + COMPLETED idempotency
        A2-->>LB: Exact terminal response returned to waiting client
    end
```

---

## 6. Allocation Optimization & Complexity

- **Objective**: Lexicographic `(minimize distinct shipment nodes, tie-break minimize sum of node distances)`.
- **Solver (Bounded Branch-and-Bound Set Cover)**:
  1. **Single-node fast path** ($O(N \cdot m)$): selects minimum-distance node covering all $m$ cart SKUs when one exists.
  2. **Sound dominance pruning**: node $A$ prunes node $B$ only when $d_A \le d_B$ and $A$ alone satisfies full `demand[s]` for every SKU $s$ stocked at $B$ (so multi-node quantity splits are never pruned).
  3. **Warm-start upper bound**: computed from nearest-line greedy and max-coverage greedy.
  4. **Branch-and-Bound search**: branches on the Minimum-Remaining-Values (MRV) SKU, prunes via count and quantity lower bounds, and enforces a strict budget of **`5,000` visited search nodes / `20 ms` CPU time** (`BOUNDED_BEST` fallback to best incumbent if hit). Worst-case time per call is strictly $O(1)$ bounded (`<= 20 ms`); observed p95 across 200 multi-SKU carts is `0.297 ms`.

---

## 7. Failure Modes & Deliberate Scope Trade-Offs

| Failure Mode | Detection | Recovery / Mitigation |
| :--- | :--- | :--- |
| Replica `kill -9` pre-gateway (`PAYMENT_PENDING`) | Expired `lease_expires_at` + gateway `404` | Surviving replica compensates `reserved -> available`, sets `FAILED` (`503`) |
| Replica `kill -9` post-gateway (`PAYMENT_PENDING` / `SUCCEEDED`) | Expired `lease_expires_at` + gateway query | `CHARGED` -> finishes Step 3 (`CONFIRMED`); `PENDING`/`503` -> `PAYMENT_UNKNOWN` |
| Payment gateway timeout / `503` | HTTP timeout / 5xx | Enters `PAYMENT_UNKNOWN`; stock remains `reserved` until reconciler resolves |
| Abandoned cart hold | `reservations.expires_at <= NOW()` | Reaper via `FOR UPDATE SKIP LOCKED` restores stock within ~1 s |
| Concurrent idempotent retry | `idempotency_keys` PK conflict | Polls until `COMPLETED` (or steals expired pre-saga lease with `order_id IS NULL`) |

**Deliberate Scope Cuts & Remaining Risks**:
- **Single PostgreSQL primary**: Eliminates distributed 2PC overhead and ensures strict linearizability, at the cost of Postgres being a SPOF without streaming HA (Patroni/Multi-AZ).
- **Unverified `PAYMENT_UNKNOWN` hold retention**: After `max_reconcile_attempts=30`, unverified `PENDING`/`UNREACHABLE` orders intentionally remain in `PAYMENT_UNKNOWN` (retaining `reserved` stock and polling every `60 s`) rather than releasing stock and risking overselling a charged order. *Risk*: if the payment gateway stays permanently dark past 6 minutes, those `PAYMENT_UNKNOWN` holds remain `reserved` until the gateway recovers or an operator resolves them.
- **Static `shard_count` per SKU/node at seed time**: Avoids online shard splitting complexity; an unexpected viral SKU keeps `K=4` until re-seeded.
- **Per-order sequential optimization**: Trades cross-order wave batching for sub-millisecond checkout latency.
- **Polling workers (`1 s` / `40 ms`)**: Simpler multi-replica coordination via Postgres row locks instead of Kafka/LISTEN-NOTIFY, trading up to ~1 s worker latency.
