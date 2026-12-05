# Design Details: Locking, Saga Transitions, & Allocation Proof

This document supplements the 2-page [DESIGN.md](../DESIGN.md) with detailed concurrency state machines, sequence diagrams, `SKIP LOCKED` / deadlock analysis, and architectural trade-offs.

---

## 1. Lock Acquisition Hierarchy & Deadlock Analysis (`app/inventory.py`)

![Lock Acquisition Hierarchy](./diagrams/lock_order.png)

```mermaid
flowchart TD
    L1["1. orders row lock (SELECT ... FOR UPDATE)\nSaga transitions, compensation, Step 3 confirm, dangling idempotency recovery"] --> L2["2. reservations row lock (SELECT ... FOR UPDATE / SKIP LOCKED)\nCheckout lock, explicit DELETE release, expiry reaper, compensate, confirm"]
    L2 --> L3["3. inventory_shards row locks\nStrictly ascending COLLATE 'C' (sku_id, node_id, shard_id)"]
    L3 --> L3A["Fast Path 1: single random shard UPDATE WHERE available >= qty\nFast Path 2 (K>1): FOR UPDATE SKIP LOCKED LIMIT 1"]
    L3 --> L3B["Multi-Shard Split:\nAttempts 0..2: FOR UPDATE SKIP LOCKED (no convoy)\nAttempts 3+: committed SUM check + blocking FOR UPDATE + re-plan pass"]
    L3 --> L3C["Step 3 SAVEPOINT Rebalance:\nPre-lock sorted(old_pairs | new_pairs) x shard_id ASC"]
```

### `SKIP LOCKED` False-`409` Prevention & Test 15 Deadlock Audit

1. **Why naive `SKIP LOCKED` fails**: Skipping a locked shard can leave unlocked shards below `qty` even though combined committed stock is sufficient (either because the lock holder won't consume the stock, or because another warehouse still has uncontested stock).
2. **How `app/inventory.py` + `app/saga.py` handle it**:
   - Attempts `0 .. max(1, max_reserve_retries - 2) - 1` (`0..2`) run non-blocking `FOR UPDATE SKIP LOCKED` multi-shard queries so burst traffic avoids row-lock convoys.
   - Attempts `>= max(1, max_reserve_retries - 2)` (`3..max_reserve_retries + 2`) check committed `SUM(available) >= qty` and fall back to blocking `SELECT ... ORDER BY shard_id ASC FOR UPDATE` on that node. If contending transactions consumed the planned node while other nodes still retain committed stock (`Test 12b` 3-node cascade), `_check_or_finalize_oos_on_contention` (`app/saga.py`) detects `plan.feasible == True` and allows bounded extra re-planning onto unaffected nodes—preventing `"Contended stock exhausted"` from firing while global committed stock remains.
3. **`40P01` Deadlocks & `COLLATE "C"`**:
   - Under `en_US.utf8`, `'SKU-10'` vs `'SKU_2'` sorts opposite Python tuple ordering, causing inverse lock orders across replicas. Both `release_reservation_shards` and `finalize_allocation_and_confirm` sort SQL rows with `ORDER BY sku_id COLLATE "C" ASC, node_id COLLATE "C" ASC, shard_id ASC`, and `ANALYZE` post-seed ensures `EXPLAIN` selects `Index Scan using inventory_shards_pkey`. Any rare PostgreSQL `40P01` tuple-queue race is caught by `run_tx_with_deadlock_retry` (`app/db.py`) and the Step 1 retry loop, yielding zero HTTP `500`s.

---

## 2. Checkout Saga State Machine & Crash Sequence

![Checkout Saga State Machine](./diagrams/saga_state_machine.png)

```mermaid
stateDiagram-v2
    [*] --> PAYMENT_PENDING: "Step 1 Tx1: reserve or lock ACTIVE hold + 5s lease"
    PAYMENT_PENDING --> PAYMENT_SUCCEEDED: "CHARGED (Step 2 / Recovery)"
    PAYMENT_PENDING --> PAYMENT_DECLINED: "DECLINED / NOT_CHARGED -> release stock (402)"
    PAYMENT_PENDING --> FAILED: "Lease expired + gateway 404 -> release stock (503)"
    PAYMENT_PENDING --> PAYMENT_UNKNOWN: "Timeout / 5xx / PENDING / UNREACHABLE -> keep held (202)"
    PAYMENT_UNKNOWN --> PAYMENT_SUCCEEDED: "Reconcile CHARGED"
    PAYMENT_UNKNOWN --> PAYMENT_DECLINED: "Reconcile DECLINED / NOT_CHARGED -> release stock"
    PAYMENT_UNKNOWN --> FAILED: "Reconcile 404 NOT_FOUND -> release stock"
    PAYMENT_UNKNOWN --> PAYMENT_UNKNOWN: "PENDING / UNREACHABLE -> backoff; >=30 attempts: unverified_manual_review + 60s poll"
    PAYMENT_SUCCEEDED --> CONFIRMED: "Step 3 Tx3 / Recovery: reserved -> sold (201)"
    CONFIRMED --> [*]
    PAYMENT_DECLINED --> [*]
    FAILED --> [*]
```

![Checkout, Crash Recovery, & Idempotency Sequence](./diagrams/checkout_sequence.png)

```mermaid
sequenceDiagram
    participant C as Client
    participant LB as Nginx LB
    participant A1 as API Replica 1
    participant PG as PostgreSQL 16
    participant PAY as Payment Service
    participant A2 as API Replica 2

    C->>LB: POST /checkout (Idempotency-Key: K)
    LB->>A1: Forward request
    A1->>PG: Tx1: idempotency(IN_PROGRESS), reserve shards, order(PAYMENT_PENDING, lease=5s)
    PG-->>A1: Committed (no DB locks held during HTTP)

    par Concurrent duplicate retry
        C->>LB: POST /checkout (Idempotency-Key: K)
        LB->>A2: Forward duplicate
        A2->>PG: Poll idempotency_keys every 40ms
    and External payment attempt
        A1->>PAY: POST /charges (pay-{order_id})
    end

    alt Happy path (CHARGED)
        PAY-->>A1: 200 CHARGED
        A1->>PG: Tx2.5: UPDATE order -> PAYMENT_SUCCEEDED (if PAYMENT_PENDING)
        A1->>PG: Tx3: reserved -> sold, order -> CONFIRMED, idempotency -> COMPLETED (201)
        A1-->>LB: 201 CONFIRMED
        A2-->>LB: 201 CONFIRMED (identical payload)
    else Timeout / 5xx (PAYMENT_UNKNOWN)
        PAY-->>A1: Timeout (>1.5s) / 5xx
        A1->>PG: Tx2c: order -> PAYMENT_UNKNOWN, idempotency -> COMPLETED (202), keep reserved
        A1-->>LB: 202 PAYMENT_UNKNOWN
        A2->>PG: Reconciler polls GET /charges/pay-{order_id} -> confirm or compensate
    else Replica SIGKILL (any of the 6 crash points)
        Note over A1: Killed mid-saga (incl. mid-TX3 or mid-idempotency persist)
        Note over LB,A2: Nginx retries non_idempotent OR client retries Idempotency-Key
        A2->>PG: Crash Recovery claims expired lease / dangling idempotency key
        A2->>PAY: GET /charges/pay-{order_id} (if PAYMENT_PENDING)
        A2->>PG: Complete CONFIRMED / FAILED / PAYMENT_DECLINED / PAYMENT_UNKNOWN + COMPLETED idempotency
        A2-->>LB: Exact terminal response returned
    end
```

---

## 3. Bounded Branch-and-Bound Allocation Optimizer (`app/optimizer.py`)

- **Objective**: Lexicographic `(minimize distinct shipment nodes, tie-break minimize sum of Haversine node distances)`.
- **Four-Stage Exact Pipeline**:
  1. **Single-node fast path** ($O(N \cdot m)$): picks closest node satisfying full `demand` when one exists.
  2. **Sound dominance pruning**: node $A$ prunes node $B$ iff $d_A \le d_B$ and $A$ alone covers full `demand[s]` for every SKU $s$ stocked at $B$ (split-shipment pairs remain unpruned).
  3. **Warm-start upper bound**: computed from nearest-line greedy and max-coverage greedy heuristics.
  4. **Branch-and-Bound**: branches on the Minimum-Remaining-Values (MRV) SKU, prunes via count and quantity lower bounds, and enforces a strict budget (`5,000` visited nodes / `20 ms` CPU time -> `BOUNDED_BEST` feasible fallback). Proven equivalent to $2^N$ brute force across 600 randomized instances (`tests/test_optimizer.py`).

---

## 4. "Why Not X?" Architectural Trade-Offs

| Alternative Rejected | Reason Not Chosen | Trade-Off Accepted |
| :--- | :--- | :--- |
| **Redis / Lua-only counters** | Dual-writing Redis holds + Postgres orders creates crash-window split-brain on `kill -9` unless complex CDC/reconciliation reconciles lost updates. | Lower peak single-row writes than RAM; overcome horizontally per SKU via `K=16` Postgres shards. |
| **Distributed 2PC / XA across API, DB, Gateway** | Payment gateways do not participate in XA locks; holding DB locks during external HTTP exhausts pools under 5% timeouts. | Asynchronous `PAYMENT_UNKNOWN` reconciliation state adds brief hold lock until gateway settles. |
| **Pure Optimistic Concurrency Control (CAS only)** | Hot flash-sale items (`K=1`) suffer retry storms under 120-way contention when every failure restarts from scratch. | Per-shard row locks spread via `K=16` probes + `SKIP LOCKED LIMIT 1`. |
| **Global ILP / Cross-order wave batching** | Cross-order batching delays checkout responses and adds solver variance (`>100 ms`). | Per-order `O(1)` bounded Branch-and-Bound trades cross-order global optimality for `< 1 ms` latency. |
| **Kafka / External Broker Outbox** | Adds Zookeeper/Kraft/consumer-group infra and deployment complexity beyond clean `docker compose up`. | Stateless `1 s` / `40 ms` PostgreSQL `SKIP LOCKED` workers add up to ~1 s expiry/recovery latency. |
