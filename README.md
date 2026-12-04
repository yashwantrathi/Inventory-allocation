# Omnichannel Inventory Reservation & Allocation Engine (Aptos P1)

A high-concurrency, crash-recoverable omnichannel inventory reservation, payment saga, and set-cover fulfilment allocation engine built with **FastAPI**, **PostgreSQL 16**, **aiohttp**, and **Nginx**.

See [DESIGN.md](./DESIGN.md) for the component diagram, data model, consistency choices, failure-mode matrix, and deliberate scope trade-offs.

---

## Architecture Highlights

- **Zero Oversell Without Global Table Locks**: Inventory per `(sku_id, node_id)` is partitioned into $K$ sharded counters (`inventory_shards`, $K=16$ for hot SKUs, $K=4$ for normal SKUs). Database `CHECK` constraints enforce `available >= 0`, `reserved >= 0`, `sold >= 0`, and `available + reserved + sold = initial_sellable` on every shard row.
- **Deadlock-Free Canonical Locking**: All shard acquisitions, releases, confirmations, and Step 3 rebalancing swaps pre-lock targets in strict `(sku_id, node_id, shard_id)` ascending order, with reservation headers locked strictly before shards.
- **Exact Bounded Set-Cover Allocation**: Minimizes distinct shipments first, then total Haversine distance, using a single-node $O(N \cdot m)$ fast path + Bounded Branch-and-Bound with Minimum-Remaining-Values (MRV) SKU branching and `5,000`-node / `20 ms` budget.
- **Payment "Unknown" & `SIGKILL` Crash Recovery**: External payment timeouts enter `PAYMENT_UNKNOWN` without releasing stock or confirming the order, and reconcile asynchronously via `GET /charges/{payment_key}`. Surviving replicas claim expired saga leases via `FOR UPDATE SKIP LOCKED` to complete allocation or compensate cleanly after `kill -9`.
- **In-Flight Idempotency Coalescing**: Every write requires `Idempotency-Key`. Concurrent duplicate requests wait for the active owner (or reclaim expired pre-saga leases) and return the exact original HTTP status code and JSON body.
- **Level 2 & Level 3 Extensions**:
  - Strictly beats greedy split-shipment rate (`34.0%` vs `98.5%` on 200 multi-SKU carts).
  - Survives mid-saga `SIGKILL` with zero leaked reservations.
  - Hot-SKU sharded counters (`3.34x` `/reservations` and `2.85x` `/checkout` throughput gain).
  - Allocation Explanation API (`GET /orders/{order_id}/allocation-explanation` and `POST /allocations/plan`).

---

## Project Layout

```
├── DESIGN.md                        # Architecture, consistency model, failure modes & trade-offs
├── docker-compose.yml               # Postgres 16 + payment-mock + api-1 + api-2 + nginx lb
├── Dockerfile                       # API service image
├── db/schema.sql                    # PostgreSQL DDL with conservation CHECK constraints
├── app/                             # Application code (FastAPI + asyncpg + optimizer + saga workers)
├── nginx/nginx.conf                 # Reverse proxy load balancer with non-idempotent failover
├── tests/                           # Unit & property tests (pytest)
└── harness/                         # Separate verification harness
    ├── mock_payment/                # Standalone mock gateway (15% decline, 5% timeout/unknown)
    ├── generator.py                 # 5 warehouses + 200 stores + 50 SKUs (~1,200 units) generator
    ├── invariant_checker.py         # Direct Postgres + payment-ledger conservation verifier
    ├── run_worked_examples.py       # Automated runner for all 8 worked examples + SIGKILL
    ├── run_dod.py                   # 5,000 concurrent checkouts + SIGKILL + 500 replays + invariants
    ├── benchmark_allocation.py      # Greedy vs Branch-and-Bound split-shipment benchmark
    └── benchmark_hot_sku.py         # Unsharded (K=1) vs Sharded (K=16) throughput benchmark
```

---

## Quick Start

### 1. Start the Full Stack

```bash
docker compose up -d --build
```

Services exposed locally:
- Load Balancer (Nginx -> `api-1`, `api-2`): `http://127.0.0.1:8000`
- Replica 1 (`api-1`): `http://127.0.0.1:8001`
- Replica 2 (`api-2`): `http://127.0.0.1:8002`
- Mock Payment Gateway: `http://127.0.0.1:8090`
- PostgreSQL 16: `postgresql://postgres:postgres@127.0.0.1:5432/inventory`

### 2. Set Up Python Environment for Tests & Harness

```bash
python -m venv .venv
# Windows PowerShell:
.\.venv\Scripts\Activate.ps1
# Linux / macOS / Git Bash:
# source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Run Unit & Harness Suites

```bash
# Unit & conservation property tests
pytest -v

# All 8 worked examples (including live docker kill -s SIGKILL mid-saga)
python -m harness.run_worked_examples

# Full Definition-of-Done chaos run (5,000 checkouts, SIGKILL, 500 replays, invariants)
python -m harness.run_dod

# Level 2 allocation split-shipment benchmark (Greedy vs Branch-and-Bound)
python -m harness.benchmark_allocation

# Level 3 Hot-SKU sharding benchmark (K=1 vs K=16)
python -m harness.benchmark_hot_sku

# Standalone invariant check anytime
python -m harness.invariant_checker
```

---

## Verified Test & Benchmark Results

All numbers below were measured directly against the running 5-container Docker Compose stack:

- **Unit & Property Tests (`pytest -v`)**: `10/10` passed (`0.40s`).
- **8 Worked Examples (`python -m harness.run_worked_examples`)**: `8/8` passed in `19.68s` (automatic expiry without API calls, 2-replica last-unit race, payment decline release, `PAYMENT_UNKNOWN` reconciliation for both `CHARGED` and `NOT_CHARGED`, fewest-shipments consolidation + explanation API, safety-stock protection, concurrent in-flight `Idempotency-Key` coalescing, and live `SIGKILL` mid-saga recovery).
- **5,000-Checkout DoD Chaos Run (`python -m harness.run_dod`)**:
  - `5,000` concurrent checkouts across `50` SKUs & `205` nodes (`1,200` initial sellable units) at `218.9 req/s` (`p50 = 276.8 ms`, `p95 = 1,014.43 ms`), with `api-1` killed mid-burst via `SIGKILL`.
  - Responses: `857` × `201`, `60` × `202` (`PAYMENT_UNKNOWN`), `184` × `402` (`PAYMENT_DECLINED`), `3,899` × `409` (`OUT_OF_STOCK`), **`0` × `500`**, **`0` × `502`**, **`0` interrupted sockets**.
  - `500/500` random `Idempotency-Key` replays returned identical status codes & payloads (`orders_before_replay == orders_after_replay == 1,101`).
  - Final state after recovery & reconciliation: `889 CONFIRMED` orders matching `889 CHARGED` payment ledger entries, `212 PAYMENT_DECLINED`, `1,186 sold + 0 reserved + 14 available = 1,200 initial_sellable`, zero safety-stock violations.
- **Allocation Optimizer (`python -m harness.benchmark_allocation`, 200 multi-SKU carts)**:
  - Greedy nearest-line baseline split-shipment rate: **`98.5%`** (`3.215` avg shipments, `46.17 km` avg distance).
  - Bounded Branch-and-Bound split-shipment rate: **`34.0%`** (`1.340` avg shipments, `36.61 km` avg distance) — **`375` shipments saved**, `p95` solve time **`0.38 ms`** (`max = 0.462 ms`).
- **Hot-SKU Sharding (`python -m harness.benchmark_hot_sku`, 1,200 requests @ concurrency 120)**:
  - `/reservations`: `137.4 req/s` (`K=1`, `p95 = 2,458.68 ms`) → **`458.5 req/s`** (`K=16`, `p95 = 597.27 ms`) = **`3.34x` throughput gain**, **`75.7%` p95 latency reduction**.
  - `/checkout`: `71.5 req/s` (`K=1`, `p95 = 4,034.98 ms`) → **`204.0 req/s`** (`K=16`, `p95 = 1,240.52 ms`) = **`2.85x` throughput gain**, **`69.3%` p95 latency reduction**.

---

## Key API Endpoints

| Method & Path | Description |
| :--- | :--- |
| `GET /health` | Replica health & DB connectivity check |
| `POST /admin/seed` | Seed nodes (`WAREHOUSE`/`STORE`), safety stock, and shard counts |
| `GET /inventory` | Aggregated `initial`, `available`, `reserved`, `sold`, `safety_stock` |
| `GET /inventory/{sku_id}/{node_id}` | Node & per-shard counter breakdown |
| `POST /allocations/plan` | Dry-run optimal allocation + explanation without mutating stock |
| `POST /reservations` | Hold cart lines with TTL (`Idempotency-Key` required) |
| `GET /reservations/{id}` | Inspect reservation status & lines |
| `DELETE /reservations/{id}` | Release an `ACTIVE` hold (`Idempotency-Key` required) |
| `POST /checkout` | 3-step checkout saga from `reservation_id` or `items` (`Idempotency-Key` required) |
| `GET /orders/{id}` | Order status, payment tx, and committed fulfilment allocations |
| `GET /orders/{id}/allocation-explanation` | Detailed "why this node" & rejected alternatives explanation |

---

## Known Limits

1. **Single PostgreSQL Primary**: Provides strict linearizability and zero-oversell without 2PC complexity, but PostgreSQL itself is a single point of failure unless backed by synchronous streaming replication (e.g., Patroni).
2. **Static Shard Counts**: `shard_count` is assigned at seed time; an unpredicted SKU spiking from normal traffic to flash-sale traffic remains at `K=4` until re-sharded.
3. **Per-Order Sequential Optimization**: Each order optimizes independently without cross-order wave batching; global optimality across simultaneous orders is traded for sub-millisecond checkout latency.
4. **Polling-Based Background Workers**: `expiry_reaper`, `payment_reconciler`, and `saga_crash_recovery` poll every `1s` using `FOR UPDATE SKIP LOCKED`, adding up to ~1s tail latency on expiry/recovery.
5. **In-Flight Idempotency Polling**: Concurrent duplicates poll every `40 ms` rather than using PostgreSQL `LISTEN/NOTIFY`, trading minimal DB reads under high contention for simpler multi-replica code.

---

## What I Would Do Next With Another Week

1. **PostgreSQL `LISTEN/NOTIFY` for Idempotency & Instant Saga Wakeup**: Replace `40 ms` polling on in-flight idempotency coalescing and 1s worker loops with event-driven wakeups.
2. **Adaptive Hot-SKU Auto-Sharding**: Monitor lock-wait contention (`pg_stat_activity` / latency histogram) and split hot `(sku_id, node_id)` shards online without downtime.
3. **PostgreSQL Partitioned `idempotency_keys` & Archival**: Add TTL-based partition rotation so the idempotency table stays small during multi-day flash sales.
4. **OpenTelemetry + Prometheus Metrics**: Export per-step saga latency, shard contention retries, reconciliation queue depth, and split-shipment ratio to Grafana.
5. **High-Availability Postgres & CI Pipeline**: Add Patroni/pgbouncer HA failover testing and GitHub Actions CI running `pytest` + Docker Compose chaos tests on every push.

---

## Packaging Submission Zip

```bash
git archive --format=zip --output=YashwanthRathi_P1.zip HEAD
```
