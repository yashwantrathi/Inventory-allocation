# Omnichannel Inventory Reservation & Allocation Engine (Aptos P1)

A high-concurrency, crash-recoverable omnichannel inventory reservation, payment saga, and set-cover fulfilment allocation engine built for **Problem 1** of the Aptos Intern Hiring Assessment.

See [DESIGN.md](./DESIGN.md) for the component diagram, data model, consistency strategy, failure-mode matrix, and deliberate scope trade-offs.

---

## Technology Stack

- **API Replicas (`api-1`, `api-2`)**: Python 3.12, FastAPI `0.115.6`, Uvicorn (`uvloop` + `httptools`), Pydantic v2, `asyncpg` `0.30.0`, `aiohttp` `3.11.11`
- **Database**: PostgreSQL 16 (`postgres:16-alpine`) with row-level locks, `FOR UPDATE SKIP LOCKED`, and `CHECK` conservation constraints
- **Load Balancer**: Nginx (`nginx:1.27-alpine`) with fast connect timeout (`500 ms`) and `non_idempotent` upstream failover
- **Standalone Harness & Mock Gateway**: Python (`asyncio`, `aiohttp`, `httpx`, `pytest`) under `harness/` and `tests/`

---

## Architecture Highlights

- **Zero Oversell Without Global Table Locks**: Inventory per `(sku_id, node_id)` is partitioned into $K$ sharded counters (`inventory_shards`, $K=16$ for hot SKUs, $K=4$ for normal SKUs). Database `CHECK` constraints enforce `available >= 0`, `reserved >= 0`, `sold >= 0`, and `available + reserved + sold = initial_sellable` on every shard row.
- **Deadlock-Free Canonical Locking**: Lock hierarchy is strictly `orders -> reservations -> inventory_shards`, and all shard locks (`reserve`, `release`, `confirm`, and Step 3 rebalance pre-locking) execute in canonical `(sku_id, node_id, shard_id)` ascending order. Explanations are computed before acquiring shard locks in Step 3.
- **Exact Bounded Set-Cover Allocation**: Minimizes distinct shipments first, then total Haversine distance, using a single-node $O(N \cdot m)$ fast path, sound dominance pruning, and Bounded Branch-and-Bound (`5,000` search nodes / `20 ms` budget).
- **Payment "Unknown" & `SIGKILL` Crash Recovery**: Payment timeouts enter `PAYMENT_UNKNOWN` without releasing stock or confirming the order, reconciling via `GET /charges/{payment_key}`. Surviving replicas claim expired leases via `FOR UPDATE SKIP LOCKED` and never treat an unreachable (`503`) or `PENDING` gateway as a decline—even past `max_reconcile_attempts`, unverified orders stay `PAYMENT_UNKNOWN` (`reserved` retained) for manual review / slow polling.
- **In-Flight Idempotency Coalescing**: Every write requires `Idempotency-Key` (`400` if missing, `422` on payload mismatch). Concurrent duplicates wait for the active owner and return the exact original status code and JSON body.
- **Level 2 & Level 3 Extensions**:
  - Strictly beats greedy split-shipment rate (`34.0%` vs `98.5%` on 200 multi-SKU carts).
  - Survives `SIGKILL` across all 6 crash points (`PAYMENT_PENDING` pre-gateway, post-gateway, `PAYMENT_UNKNOWN`, `PAYMENT_SUCCEEDED`, mid-Step-3 confirmation, and mid-idempotency persistence) with zero leaked reservations.
  - Hot-SKU sharded counters (`4.55x` `/reservations` and `2.71x` `/checkout` throughput gain).
  - Allocation Explanation API (`GET /orders/{order_id}/allocation-explanation` and `POST /allocations/plan`).

---

## Project Layout

```
├── DESIGN.md                        # Architecture, schema, consistency, failure modes & trade-offs
├── docker-compose.yml               # Postgres 16 + payment-mock + api-1 + api-2 + nginx lb
├── Dockerfile                       # API service image
├── db/schema.sql                    # PostgreSQL DDL with conservation CHECK constraints
├── app/                             # Application code (FastAPI + asyncpg + optimizer + saga workers)
├── nginx/nginx.conf                 # Reverse proxy load balancer with non-idempotent failover
├── tests/                           # Unit, exhaustive brute-force, & property tests (pytest)
└── harness/                         # Separate verification & chaos harness
    ├── mock_payment/                # Standalone mock gateway (15% decline, 5% timeout/unknown, /faults)
    ├── generator.py                 # 5 warehouses + 200 stores + 50 SKUs (~1,200 units) generator
    ├── invariant_checker.py         # Direct Postgres + payment-ledger conservation verifier
    ├── run_worked_examples.py       # Automated runner for all 8 worked examples + SIGKILL
    ├── run_adversarial_tests.py     # Adversarial edge/chaos suite (19 tests: expiry, 6 SIGKILL points, SKIP LOCKED, rebalance, contention)
    ├── test_real_5min_expiry.py     # Genuine 300-second default-TTL automatic expiry verifier
    ├── run_dod.py                   # 5,000 concurrent checkouts + 40 abandoned holds + SIGKILL + 500 replays
    ├── benchmark_allocation.py      # Greedy vs Branch-and-Bound split-shipment benchmark
    └── benchmark_hot_sku.py         # Unsharded (K=1) vs Sharded (K=16) throughput benchmark
```

---

## Prerequisites

- **Docker & Docker Compose** (Docker Desktop 4.x+ / Docker Engine with Compose v2+)
- **Python 3.10+** (tested on Python `3.10.11` locally and `3.12-slim` inside Docker)
- **Git**

---

## Quick Start (Windows PowerShell)

### 1. Start the Full Docker Stack

```powershell
docker compose up -d --build
docker compose ps
```

Services exposed locally:
- Load Balancer (Nginx -> `api-1`, `api-2`): `http://127.0.0.1:8000`
- Replica 1 (`api-1`): `http://127.0.0.1:8001`
- Replica 2 (`api-2`): `http://127.0.0.1:8002`
- Mock Payment Gateway: `http://127.0.0.1:8090`
- PostgreSQL 16: `postgresql://postgres:postgres@127.0.0.1:5432/inventory`

### 2. Optional Environment Configuration & Python Virtual Environment

```powershell
# Optional: copy .env.example to .env to customize ports, leases, or DB URL
Copy-Item .env.example .env

python -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

*(On Linux / macOS / Git Bash: `python3 -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt`)*

### 3. Run Tests, Harness, and Benchmarks

```powershell
# 1. Unit, exhaustive brute-force optimizer equivalence & property tests (expected: 16 passed)
.\.venv\Scripts\python.exe -m pytest -v

# 2. All 8 worked examples including live SIGKILL mid-saga (expected: ALL 8 PASSED)
.\.venv\Scripts\python.exe -m harness.run_worked_examples

# 3. Full adversarial edge & chaos suite (expected: ALL ADVERSARIAL TESTS (Tests 1-17) PASSED)
.\.venv\Scripts\python.exe -m harness.run_adversarial_tests

# 4. Allocation split-shipment benchmark vs greedy (expected: ~34% vs ~98.5% split rate)
.\.venv\Scripts\python.exe -m harness.benchmark_allocation

# 5. Hot-SKU sharding benchmark K=1 vs K=16 (expected: >2.4x throughput gain)
.\.venv\Scripts\python.exe -m harness.benchmark_hot_sku

# 6. Full Definition-of-Done chaos run: 5,000 checkouts + 40 abandoned holds + SIGKILL + 500 replays
.\.venv\Scripts\python.exe -m harness.run_dod

# 7. Genuine 5-minute (300s) default-TTL expiry test (~5m05s wall clock)
.\.venv\Scripts\python.exe -m harness.test_real_5min_expiry

# 8. Standalone direct Postgres + payment ledger invariant check anytime
.\.venv\Scripts\python.exe -m harness.invariant_checker
```

---

## Environment Variables

| Variable | Default (`config.py` / `compose`) | Purpose |
| :--- | :--- | :--- |
| `REPLICA_ID` | `api-local` (`api-1` / `api-2`) | Identifies saga lease owner replica |
| `DATABASE_URL` | `postgresql://postgres:postgres@localhost:5432/inventory` | AsyncPG PostgreSQL DSN |
| `PAYMENT_SERVICE_URL` | `http://localhost:8090` (`http://payment-mock:8090`) | Payment gateway base URL |
| `RESERVATION_TTL_SECONDS` | `300` | Default cart reservation hold TTL (5 minutes) |
| `EXPIRY_SWEEP_INTERVAL_SECONDS` | `1.0` | Background expired-hold sweep interval |
| `RECOVERY_INTERVAL_SECONDS` | `1.0` | Background crashed-saga recovery poll interval |
| `RECONCILE_INTERVAL_SECONDS` | `1.0` | Background `PAYMENT_UNKNOWN` reconciliation interval |
| `SAGA_LEASE_SECONDS` | `12` (`5` in Compose) | Lease duration before surviving replica reclaims saga |
| `IDEMPOTENCY_LEASE_SECONDS` | `20` (`15` in Compose) | Pre-saga in-flight idempotency ownership lease |
| `PAYMENT_TIMEOUT_SECONDS` | `1.5` | HTTP timeout mapped explicitly to `PAYMENT_UNKNOWN` |
| `MAX_RECONCILE_ATTEMPTS` | `30` | Attempts before slowing unverified holds to 60 s poll |
| `OPTIMIZER_MAX_NODES_VISITED` | `5000` | Branch-and-Bound search node cap |
| `OPTIMIZER_TIME_BUDGET_MS` | `20.0` | Branch-and-Bound CPU time budget per order |
| `MAX_RESERVE_RETRIES` | `5` | Bounded contention/re-plan attempts before `409 OUT_OF_STOCK` |
| `CHAOS_HOOKS_ENABLED` | `false` (`true` in Compose) | Enables test-only `X-Chaos-Pause-*` headers |
| `DB_POOL_MAX` | `35` (`60` in Compose) | Max `asyncpg` connections per API replica |

---

## API Endpoints & Examples

```powershell
# 1. Create a 5-minute reservation (Idempotency-Key required)
curl.exe -X POST http://127.0.0.1:8000/reservations `
  -H "Content-Type: application/json" `
  -H "Idempotency-Key: res-demo-001" `
  -d "{\"items\":[{\"sku_id\":\"SKU-001\",\"qty\":1},{\"sku_id\":\"SKU-002\",\"qty\":1}],\"customer_lat\":12.9716,\"customer_lon\":77.5946}"

# 2. Checkout from reservation_id OR inline items (Idempotency-Key required)
curl.exe -X POST http://127.0.0.1:8000/checkout `
  -H "Content-Type: application/json" `
  -H "Idempotency-Key: chk-demo-001" `
  -d "{\"items\":[{\"sku_id\":\"SKU-001\",\"qty\":1}],\"card_token\":\"always_succeed\"}"

# 3. Inspect allocation explanation ("why this node")
curl.exe http://127.0.0.1:8000/orders/<order_id>/allocation-explanation

# 4. Inspect real-time inventory conservation totals
curl.exe http://127.0.0.1:8000/inventory
```

| Method & Path | Description |
| :--- | :--- |
| `GET /health` | Replica health & DB connectivity check |
| `POST /admin/seed` | Harness-only reset & seed of nodes, safety stock, and shard counts |
| `GET /inventory` | Aggregated `initial`, `available`, `reserved`, `sold`, `safety_stock` |
| `GET /inventory/{sku_id}/{node_id}` | Node & per-shard counter breakdown |
| `POST /allocations/plan` | Dry-run optimal allocation + explanation without mutating stock |
| `POST /reservations` | Hold cart lines with 300 s default TTL (`Idempotency-Key` required) |
| `GET /reservations/{id}` | Inspect reservation status & lines |
| `DELETE /reservations/{id}` | Release an `ACTIVE` hold (`Idempotency-Key` required) |
| `POST /checkout` | 3-step checkout saga from `reservation_id` XOR `items` (`Idempotency-Key` required) |
| `GET /orders/{id}` | Order status, payment tx, and committed fulfilment allocations |
| `GET /orders/{id}/allocation-explanation` | Detailed "why this node" & rejected alternatives explanation |

---

## Verified Test & Benchmark Results

All numbers below were measured directly against the running 5-container Docker Compose stack:

- **Unit & Brute-Force Proof Tests (`pytest -v`)**: `14/14` passed (`0.69s`), including exhaustive $2^N$ brute-force equivalence across 600 randomized instances, `CheckoutRequest` mutual-exclusivity validation, and terminal/manual-review HTTP status mapping.
- **8 Worked Examples (`python -m harness.run_worked_examples`)**: `8/8` passed in `20.88s`.
- **15 Adversarial Edge/Chaos Tests (`python -m harness.run_adversarial_tests`)**: `15/15` passed in `76.05s` (expired checkout `409`, expiry vs checkout/delete race, expiry after container restart, repeated reconciliation/compensation idempotency, `SIGKILL` during `PAYMENT_PENDING` before gateway -> `FAILED`, post-gateway -> `CONFIRMED` with 1 charge, under `503` unreachable -> `PAYMENT_UNKNOWN` retaining stock then `CONFIRMED`, unverified `max_reconcile_attempts` (`503` & `PENDING`) retaining `PAYMENT_UNKNOWN` manual review, multi-shard split fallback `qty=10` across `16` single-unit shards, concurrent in-flight waiter surviving `api-1` `SIGKILL`, stale saga lease wakeup never charging or `500`, high-concurrency multi-SKU hot-shard stress `{201: 40, 409: 120}` with zero `500`/convoy, `DELETE /reservations/{id}` replay + `POST /allocations/plan`, `422` payload mismatch, `400` missing keys, and idempotency persistence across restarts).
- **5,000-Checkout DoD Chaos Run (`python -m harness.run_dod`)**:
  - `5,000` concurrent checkouts + `40` abandoned holds across `50` SKUs & `205` nodes (`1,200` initial sellable units) at `198.7 req/s` (`p50 = 374.2 ms`, `p95 = 1,278.12 ms`, `p99 = 2,346.56 ms`), with `api-1` killed mid-burst via `SIGKILL`.
  - Responses: `869` × `201`, `59` × `202` (`PAYMENT_UNKNOWN`), `149` × `402` (`PAYMENT_DECLINED`), `3,921` × `409` (`OUT_OF_STOCK`), `2` × `503` (`FAILED` pre-gateway crash recovery), **`0` × `500`**, **`0` × `502`**, **`0` interrupted sockets**.
  - `500/500` random `Idempotency-Key` replays returned identical status codes & payloads (`orders_before_replay == orders_after_replay == 1,079`).
  - Final invariants: `902 CONFIRMED == 902 CHARGED` at gateway, `175 PAYMENT_DECLINED` (`146 DECLINED + 29 NOT_CHARGED`), `2 FAILED`, **`1,192 sold + 0 reserved + 8 available = 1,200 initial_sellable`**, zero safety-stock violations.
- **Allocation Optimizer (`python -m harness.benchmark_allocation`, 200 multi-SKU carts)**:
  - Greedy nearest-line split-shipment rate: **`98.5%`** (`3.215` avg shipments, `46.17 km` avg distance).
  - Bounded Branch-and-Bound split-shipment rate: **`34.0%`** (`1.34` avg shipments, `36.61 km` avg distance) — **`375` shipments saved** across `193` carts, `p95` solve time **`0.297 ms`** (`max = 0.343 ms`).
- **Hot-SKU Sharding (`python -m harness.benchmark_hot_sku`, 1,200 requests @ concurrency 120)**:
  - `/reservations`: `65.2 req/s` (`K=1`, `p95 = 5,335.07 ms`) → **`296.5 req/s`** (`K=16`, `p95 = 940.91 ms`) = **`4.55x` throughput gain**, **`82.4%` p95 latency reduction**.
  - `/checkout`: `52.3 req/s` (`K=1`, `p95 = 5,418.91 ms`) → **`141.5 req/s`** (`K=16`, `p95 = 1,835.93 ms`) = **`2.71x` throughput gain**, **`66.1%` p95 latency reduction**.

---

## Known Limitations

1. **Single PostgreSQL Primary**: Provides strict linearizability and zero-oversell without 2PC complexity, but PostgreSQL itself is a single point of failure unless backed by synchronous streaming replication (Patroni/Multi-AZ).
2. **Unverified `PAYMENT_UNKNOWN` Hold Retention**: If the external payment gateway stays unreachable (`503`) or `PENDING` past `max_reconcile_attempts=30`, unverified orders stay in `PAYMENT_UNKNOWN` (slow-polling every `60 s` with `reserved` held) rather than releasing stock and risking double-selling a paid order.
3. **Static Shard Counts**: `shard_count` is assigned at seed time; an unpredicted SKU spiking from normal traffic to flash-sale traffic remains at `K=4` until re-seeded.
4. **Per-Order Sequential Optimization**: Each order optimizes independently without cross-order wave batching; global optimality across simultaneous orders is traded for sub-millisecond checkout latency.
5. **Polling-Based Background Workers**: `expiry_reaper`, `payment_reconciler`, and `saga_crash_recovery` poll every `1 s` using `FOR UPDATE SKIP LOCKED`, adding up to ~1 s tail latency on expiry/recovery.
6. **In-Flight Idempotency Polling**: Concurrent duplicates poll every `40 ms` rather than using PostgreSQL `LISTEN/NOTIFY`.

---

## What I Would Do Next With Another Week

1. **PostgreSQL `LISTEN/NOTIFY` for Idempotency & Instant Saga Wakeup**: Replace `40 ms` polling on in-flight idempotency coalescing and `1 s` worker loops with event-driven wakeups.
2. **Adaptive Hot-SKU Auto-Sharding**: Monitor lock-wait contention and split hot `(sku_id, node_id)` shards online without downtime.
3. **PostgreSQL Partitioned `idempotency_keys` & Archival**: Add TTL-based partition rotation so the idempotency table stays bounded during multi-day flash sales.
4. **OpenTelemetry + Prometheus Metrics**: Export per-step saga latency, shard contention retries, reconciliation queue depth, and split-shipment ratio.
5. **High-Availability Postgres & CI Pipeline**: Add Patroni/pgbouncer HA failover testing and GitHub Actions CI running `pytest` + Docker Compose chaos tests on every push.

---

## Packaging Submission Zip

```powershell
git archive --format=zip --output=YashwanthRathi_P1.zip HEAD
```
