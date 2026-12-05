# Omnichannel Inventory Reservation & Allocation Engine

A high-concurrency, crash-recoverable omnichannel inventory reservation, payment saga, and set-cover fulfilment allocation engine.

See [DESIGN.md](./DESIGN.md) (1–2 page executive overview), [DESIGN.pdf](./DESIGN.pdf) (rendered PDF with diagrams), and [docs/DESIGN_DETAIL.md](./docs/DESIGN_DETAIL.md) (extended state/sequence diagrams and trade-offs).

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
  - Survives `SIGKILL` across all 6 crash points (`PAYMENT_PENDING` pre-gateway, post-gateway, `PAYMENT_UNKNOWN`, `PAYMENT_SUCCEEDED`, mid-Step-3 confirmation, and mid-idempotency persistence) on both `api-1` and `api-2` with zero leaked reservations.
  - Hot-SKU sharded counters (`3.24x` `/reservations` and `2.74x` `/checkout` throughput gain).
  - Allocation Explanation API (`GET /orders/{order_id}/allocation-explanation` and `POST /allocations/plan`).

---

## Project Layout

```
├── DESIGN.md                        # 1–2 page executive design doc (assumptions, diagrams, consistency, limits)
├── DESIGN.pdf                       # Rendered PDF of DESIGN.md + diagrams (Mermaid-free inspection)
├── docs/DESIGN_DETAIL.md            # Detailed lock hierarchy, state machine, sequence diagrams & trade-offs
├── docker-compose.yml               # Postgres 16 + payment-mock + api-1 + api-2 + nginx lb (zero manual setup)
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
    ├── run_adversarial_tests.py     # Expanded adversarial chaos suite (expiry, 6 SIGKILL points, 20x race, rebalance)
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

## Quick Start

### 1. Start the Full Stack (Zero Manual Steps Required)

Works identically on **Windows PowerShell**, **Linux**, and **macOS** — no `.env` copy or flags required (`docker-compose.yml` provides all safe defaults):

```bash
docker compose up -d --build
docker compose ps
```

*(Note: plain `docker compose up` in foreground also initializes PostgreSQL schema and starts all 5 healthy services automatically; optional `.env` overrides can be copied from `.env.example`.)*

Services exposed locally:
- Load Balancer (Nginx -> `api-1`, `api-2`): `http://127.0.0.1:8000`
- Replica 1 (`api-1`): `http://127.0.0.1:8001`
- Replica 2 (`api-2`): `http://127.0.0.1:8002`
- Mock Payment Gateway: `http://127.0.0.1:8090`
- PostgreSQL 16: `postgresql://postgres:postgres@127.0.0.1:5432/inventory`

### 2. Set Up Python Virtual Environment (Tests & Harness)

**Windows PowerShell:**
```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

**Linux / macOS:**
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
```

*(Optional custom env file before local host runs: `Copy-Item .env.example .env` on Windows or `cp .env.example .env` on Linux/macOS.)*

### 3. Run Tests, Benchmarks, and DoD Suite

Replace `.\.venv\Scripts\python.exe` with `python` when inside an activated Linux/macOS `.venv`:

```powershell
# 1. Unit, exhaustive brute-force optimizer equivalence & property tests (expected: 16 passed)
.\.venv\Scripts\python.exe -m pytest -v

# 2. All 8 worked examples including live SIGKILL mid-saga (expected: ALL 8 PASSED)
.\.venv\Scripts\python.exe -m harness.run_worked_examples

# 3. Adversarial edge & chaos suite (expected: ALL ADVERSARIAL TESTS (Tests 1-17) PASSED)
.\.venv\Scripts\python.exe -m harness.run_adversarial_tests

# 4. Allocation split-shipment benchmark vs greedy (expected: ~34% vs ~98.5% split rate)
.\.venv\Scripts\python.exe -m harness.benchmark_allocation

# 5. Hot-SKU sharding benchmark K=1 vs K=16 (expected: >2.0x throughput gain)
.\.venv\Scripts\python.exe -m harness.benchmark_hot_sku

# 6. Full Definition-of-Done chaos run: 5,000 checkouts + 40 abandoned holds + SIGKILL + 500 replays
.\.venv\Scripts\python.exe -m harness.run_dod
#    Optional: kill api-2 and wait full 6 minutes post-kill:
.\.venv\Scripts\python.exe -m harness.run_dod --kill-service api-2 --post-kill-wait-sec 360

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

**Linux / macOS (`curl`):**
```bash
# 1. Create a 5-minute reservation (Idempotency-Key required)
curl -sS -X POST http://127.0.0.1:8000/reservations \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: res-demo-001" \
  -d '{"items":[{"sku_id":"SKU-001","qty":1},{"sku_id":"SKU-002","qty":1}],"customer_lat":12.9716,"customer_lon":77.5946}'

# 2. Checkout from reservation_id OR inline items (Idempotency-Key required)
curl -sS -X POST http://127.0.0.1:8000/checkout \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: chk-demo-001" \
  -d '{"items":[{"sku_id":"SKU-001","qty":1}],"card_token":"always_succeed"}'

# 3. Inspect allocation explanation ("why this node")
curl -sS http://127.0.0.1:8000/orders/<order_id>/allocation-explanation

# 4. Inspect real-time inventory conservation totals
curl -sS http://127.0.0.1:8000/inventory
```

**Windows PowerShell (`curl.exe`):**
```powershell
curl.exe -sS -X POST http://127.0.0.1:8000/reservations `
  -H "Content-Type: application/json" `
  -H "Idempotency-Key: res-demo-001" `
  -d "{\"items\":[{\"sku_id\":\"SKU-001\",\"qty\":1},{\"sku_id\":\"SKU-002\",\"qty\":1}],\"customer_lat\":12.9716,\"customer_lon\":77.5946}"

curl.exe -sS -X POST http://127.0.0.1:8000/checkout `
  -H "Content-Type: application/json" `
  -H "Idempotency-Key: chk-demo-001" `
  -d "{\"items\":[{\"sku_id\":\"SKU-001\",\"qty\":1}],\"card_token\":\"always_succeed\"}"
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

All numbers below were measured directly against the running 5-container Docker Compose stack built from the extracted `YashwanthRathi_P1.zip` submission at code commit `be0bf5f` (saved under `evidence/*.log`):

- **Unit & Brute-Force Proof Tests (`pytest -v`)**: `16/16` passed (`3.59s`), including exhaustive $2^N$ brute-force equivalence across 600 randomized instances, `CheckoutRequest` mutual-exclusivity validation, `BOUNDED_BEST` wall-clock timeout behavior, deterministic `payment_key` formatting, and terminal/manual-review HTTP status mapping.
- **Real 5-Minute Default-TTL Expiry (`python -m harness.test_real_5min_expiry`)**: Passed in `305.09 s` (`t=0s: available=7, reserved=3` → `t=285.1s: still held` → `t=305.1s: EXPIRED, available=10, reserved=0`, `bad_conservation_pairs=0`).
- **8 Worked Examples (`python -m harness.run_worked_examples`)**: `8/8` passed in `24.22s` (conservation & payment parity verified via `invariant_checker` and direct SQL).
- **Adversarial Edge/Chaos Suite (`python -m harness.run_adversarial_tests`, Tests 1–17)**: `ALL PASSED` in `142.95s`:
  - Expiry on checkout (`409 RESERVATION_EXPIRED`, `0` charges), expiry vs checkout/delete races, `Test 2b` (20/20 cross-replica last-unit races: one `201` + one `409`), and expiry across replica restarts.
  - Unverified `PAYMENT_UNKNOWN` past `max_reconcile_attempts=30` (`503 UNREACHABLE` and `PENDING`) retaining `PAYMENT_UNKNOWN` + `unverified_manual_review:*` + `reserved=1` even across `expiry_reaper` sweeps; plus `PAYMENT_UNKNOWN -> FAILED` on `404`.
  - Real `SIGKILL` (`docker kill --signal=SIGKILL`) across **all 6 saga crash points** and both replicas (`api-1` and `api-2`): `PAYMENT_PENDING` pre-gateway -> `FAILED` (`0` charges), post-gateway -> `CONFIRMED` (`1` charge), gateway `503` & mid-`PAYMENT_UNKNOWN` on `api-2` -> `CONFIRMED`, `PAYMENT_SUCCEEDED` pre-Step-3, mid-confirmation uncommitted TX3 rollback on `api-2` -> `CONFIRMED`, and mid-idempotency persistence -> `COMPLETED` (`201` duplicate return).
  - Locked-shard `SKIP LOCKED` recovery & 3-node contention cascade re-plan (`Test 12b`, zero false `409`), deterministic `payment_key` proof (`Test 12c`), `Test 14` stale-lease wakeup (`503`/`201`, zero `500`), `Test 15` 80-way hot-shard contention (`{201: 40, 409: 120}`, `sold = 80/80`, `false_409 = 0`, `deadlocks_handled = 1`), `Test 17` Step 3 `SAVEPOINT` consolidation rebalance, `422` mismatch, `400` missing key, pre-order `order_id IS NULL` lease theft, `DELETE /reservations/{id}` replay, and `POST /allocations/plan`.
- **5,000-Checkout DoD Chaos Runs (`python -m harness.run_dod`, 3 runs: `api-1`, `api-2`, and `api-1` + full `360 s` soak)**:
  - **Run #3 (`--kill-service api-1 --post-kill-wait-sec 360`, `evidence/run_dod_run3_6min.log`)**: `5,000` checkouts + `40` abandoned holds across `50` SKUs & `205` nodes (`1,200` sellable) at `171.6 req/s` (`max_in_flight = 120`, `avg_in_flight = 117.9`, `p50 = 401.88 ms`, `p95 = 1,382.74 ms`, `p99 = 3,267.69 ms`). Responses: `880` × `201`, `42` × `202`, `159` × `402`, `3,918` × `409`, `1` × `503` (`FAILED`), `0` × `500`, `0` × `502`, `0` interrupted sockets. After `360.0 s` post-kill soak: `40/40` abandoned holds expired, `500/500` replays identical (`0` new orders/charges), `900 CONFIRMED == 900 CHARGED`, `181 PAYMENT_DECLINED` (`154 DECLINED + 27 NOT_CHARGED`), `1 FAILED` (`NOT_FOUND_404`, `RELEASED`), **`1,196 sold + 0 reserved + 4 available = 1,200 initial_sellable`**, zero safety-stock breaches or duplicates.
  - **Run #1 (`api-1`, `evidence/run_dod.log`) & Run #2 (`api-2`, `evidence/run_dod_run2_api2.log`)**: `147.0 req/s` (`p50 = 506.15 ms`, `p95 = 2,252.68 ms`, `p99 = 3,391.9 ms`, `0` × `502`, `1,194 sold + 0 reserved + 6 avail`) and `169.8 req/s` (`p50 = 383.12 ms`, `p95 = 1,409.27 ms`, `p99 = 10,381.19 ms`, `1,195 sold + 0 reserved + 5 avail`); in Run #2 under immediate `api-2` `SIGKILL` failover onto single surviving `api-1`, Nginx returned `12` × `502` (`0.24%`) on tight `500 ms` connect timeout while `0` client sockets dropped and all DB/gateway invariants held cleanly (`500/500` replays identical).
- **Allocation Optimizer (`python -m harness.benchmark_allocation`, 200 multi-SKU carts)**:
  - Greedy nearest-line split-shipment rate: **`98.5%`** (`3.215` avg shipments, `46.17 km` avg distance).
  - Bounded Branch-and-Bound split-shipment rate: **`34.0%`** (`1.34` avg shipments, `36.61 km` avg distance) — **`375` shipments saved** across `193` carts, `p95` solve time **`0.377 ms`** (`p50 = 0.063 ms`, `max = 0.546 ms`).
- **Hot-SKU Sharding (`python -m harness.benchmark_hot_sku`, 1,200 requests @ concurrency 120)**:
  - `/reservations`: `102.8 req/s` (`K=1`, `p50 = 612.59 ms`, `p95 = 4,735.49 ms`, `p99 = 6,197.65 ms`) → **`332.8 req/s`** (`K=16`, `p50 = 276.27 ms`, `p95 = 845.84 ms`, `p99 = 1,269.54 ms`) = **`3.24x` throughput gain**, **`82.1%` p95 latency reduction**.
  - `/checkout`: `57.6 req/s` (`K=1`, `p50 = 1,668.75 ms`, `p95 = 4,991.95 ms`, `p99 = 7,074.96 ms`) → **`157.9 req/s`** (`K=16`, `p50 = 626.05 ms`, `p95 = 1,613.23 ms`, `p99 = 2,476.4 ms`) = **`2.74x` throughput gain**, **`67.7%` p95 latency reduction**.

---

## Known Limits

1. **Single PostgreSQL Primary**: Provides strict linearizability and zero-oversell without 2PC complexity, but PostgreSQL itself is a single point of failure unless backed by synchronous streaming replication (Patroni/Multi-AZ).
2. **Unverified `PAYMENT_UNKNOWN` Hold Retention**: If the external payment gateway stays unreachable (`503`) or `PENDING` past `max_reconcile_attempts=30`, unverified orders stay in `PAYMENT_UNKNOWN` (slow-polling every `60 s` with `reserved` held) rather than releasing stock and risking double-selling a paid order; there is no operator manual-override admin endpoint in scope.
3. **Static Shard Counts**: `shard_count` is assigned at seed time; an unpredicted SKU spiking from normal traffic to flash-sale traffic remains at `K=4` until re-seeded.
4. **Per-Order Sequential Optimization**: Each order optimizes independently without cross-order wave batching; global optimality across simultaneous orders is traded for `< 1 ms` optimization latency.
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

Build the reproducible submission archive (`YashwanthRathi_P1.zip`) from a clean clone (with one top-level project folder, preserving `.git` history and committed `evidence/` logs, while excluding `.venv`, `__pycache__`, `.pytest_cache`, and local `.env`):

```powershell
# PowerShell: clone HEAD cleanly and zip with single top-level folder YashwanthRathi_P1\
git clone . "$env:TEMP\YashwanthRathi_P1"
Compress-Archive -Path "$env:TEMP\YashwanthRathi_P1" -DestinationPath "YashwanthRathi_P1.zip" -Force
Remove-Item -Recurse -Force "$env:TEMP\YashwanthRathi_P1"
```
