# Omnichannel Inventory Reservation & Allocation Engine (Aptos P1)

A high-concurrency, crash-recoverable omnichannel inventory reservation, payment saga, and set-cover fulfilment allocation engine built with **FastAPI**, **PostgreSQL 16**, **aiohttp**, and **Nginx**.

See [DESIGN.md](./DESIGN.md) for the component diagram, data model, consistency strategy, failure-mode matrix, and deliberate scope trade-offs.

---

## Architecture Highlights

- **Zero Oversell Without Global Table Locks**: Inventory per `(sku_id, node_id)` is partitioned into $K$ sharded counters (`inventory_shards`, $K=16$ for hot SKUs, $K=4$ for normal SKUs). Database `CHECK` constraints enforce `available >= 0`, `reserved >= 0`, `sold >= 0`, and `available + reserved + sold = initial_sellable` on every shard row.
- **Deadlock-Free Canonical Locking**: Lock hierarchy is strictly `orders -> reservations -> inventory_shards`, and all shard locks (`reserve`, `release`, `confirm`, and Step 3 rebalance pre-locking) execute in canonical `(sku_id, node_id, shard_id)` ascending order. Explanations are computed before acquiring shard locks in Step 3.
- **Exact Bounded Set-Cover Allocation**: Minimizes distinct shipments first, then total Haversine distance, using a single-node $O(N \cdot m)$ fast path, sound dominance pruning, and Bounded Branch-and-Bound (`5,000` search nodes / `20 ms` budget).
- **Payment "Unknown" & `SIGKILL` Crash Recovery**: Payment timeouts enter `PAYMENT_UNKNOWN` without releasing stock or confirming the order, reconciling via `GET /charges/{payment_key}`. Surviving replicas claim expired leases via `FOR UPDATE SKIP LOCKED` and never treat an unreachable (`503`) or `PENDING` gateway as a decline.
- **In-Flight Idempotency Coalescing**: Every write requires `Idempotency-Key` (`400` if missing, `422` on payload mismatch). Concurrent duplicates wait for the active owner and return the exact original status code and JSON body.
- **Level 2 & Level 3 Extensions**:
  - Strictly beats greedy split-shipment rate (`34.0%` vs `98.5%` on 200 multi-SKU carts).
  - Survives `SIGKILL` across `PAYMENT_PENDING` (pre-gateway, post-gateway, `503` unreachable) and `PAYMENT_SUCCEEDED` with zero leaked reservations.
  - Hot-SKU sharded counters (`2.84x` `/reservations` and `2.48x` `/checkout` throughput gain).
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
    ├── run_adversarial_tests.py     # Edge/chaos suite (expiry races, restarts, 503/pending SIGKILL, 400/422)
    ├── run_dod.py                   # 5,000 concurrent checkouts + 40 abandoned holds + SIGKILL + 500 replays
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

### 3. Run Unit, Adversarial & Harness Suites

```bash
# Unit, brute-force optimizer equivalence & conservation property tests
pytest -v

# All 8 worked examples (including live docker kill -s SIGKILL mid-saga)
python -m harness.run_worked_examples

# 10 adversarial edge/chaos tests (expiry races, restarts, pre/post-gateway SIGKILL, 503, 400/422)
python -m harness.run_adversarial_tests

# Full Definition-of-Done chaos run (5,000 checkouts + 40 abandoned holds, SIGKILL, 500 replays, invariants)
python -m harness.run_dod

# Level 2 allocation split-shipment benchmark (Greedy vs Branch-and-Bound)
python -m harness.benchmark_allocation

# Level 3 Hot-SKU sharding benchmark (K=1 vs K=16)
python -m harness.benchmark_hot_sku

# Standalone invariant check anytime
python -m harness.invariant_checker
```

---

## API Examples

```bash
# 1. Create a 5-minute reservation (Idempotency-Key required)
curl -X POST http://127.0.0.1:8000/reservations \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: res-demo-001" \
  -d '{"items":[{"sku_id":"SKU-001","qty":1},{"sku_id":"SKU-002","qty":1}],"customer_lat":12.9716,"customer_lon":77.5946}'

# 2. Checkout from reservation or inline items (Idempotency-Key required)
curl -X POST http://127.0.0.1:8000/checkout \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: chk-demo-001" \
  -d '{"items":[{"sku_id":"SKU-001","qty":1}],"card_token":"always_succeed"}'

# 3. Inspect allocation explanation ("why this node")
curl http://127.0.0.1:8000/orders/<order_id>/allocation-explanation

# 4. Inspect real-time inventory conservation totals
curl http://127.0.0.1:8000/inventory
```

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
| `POST /checkout` | 3-step checkout saga from `reservation_id` OR `items` (`Idempotency-Key` required) |
| `GET /orders/{id}` | Order status, payment tx, and committed fulfilment allocations |
| `GET /orders/{id}/allocation-explanation` | Detailed "why this node" & rejected alternatives explanation |

---

## Verified Test & Benchmark Results

All numbers below were measured directly against the running 5-container Docker Compose stack:

- **Unit & Brute-Force Proof Tests (`pytest -v`)**: `13/13` passed (`0.34s`), including exhaustive $2^N$ brute-force equivalence across 200 randomized instances and `CheckoutRequest` mutual-exclusivity validation.
- **8 Worked Examples (`python -m harness.run_worked_examples`)**: `8/8` passed in `20.47s`.
- **10 Adversarial Edge/Chaos Tests (`python -m harness.run_adversarial_tests`)**: `10/10` passed in `44.73s` (expired checkout `409`, expiry vs checkout/delete race, expiry after container restart, repeated reconciliation/compensation idempotency, `SIGKILL` during `PAYMENT_PENDING` before gateway -> `FAILED`, post-gateway -> `CONFIRMED` with 1 charge, under `503` unreachable -> `PAYMENT_UNKNOWN` retaining stock then `CONFIRMED`, `422` payload mismatch, `400` missing keys, and idempotency persistence across restarts).
- **5,000-Checkout DoD Chaos Run (`python -m harness.run_dod`)**:
  - `5,000` concurrent checkouts + `40` abandoned holds across `50` SKUs & `205` nodes (`1,200` initial sellable units) at `251.0 req/s` (`p50 = 216.02 ms`, `p95 = 756.43 ms`), with `api-1` killed mid-burst via `SIGKILL`.
  - Responses: `897` × `201`, `44` × `202` (`PAYMENT_UNKNOWN`), `175` × `402` (`PAYMENT_DECLINED`), `3,878` × `409` (`OUT_OF_STOCK`), `6` × `503` (`FAILED` pre-gateway crash recovery), **`0` × `500`**, **`0` × `502`**, **`0` interrupted sockets**.
  - `500/500` random `Idempotency-Key` replays returned identical status codes & payloads (`orders_before_replay == orders_after_replay == 1,122`).
  - Final invariants: `917 CONFIRMED == 917 CHARGED` at gateway, `199 PAYMENT_DECLINED == 174 DECLINED + 25 NOT_CHARGED`, `6 FAILED`, **`1,198 sold + 0 reserved + 2 available = 1,200 initial_sellable`**, zero safety-stock violations.
- **Allocation Optimizer (`python -m harness.benchmark_allocation`, 200 multi-SKU carts)**:
  - Greedy nearest-line split-shipment rate: **`98.5%`** (`3.215` avg shipments, `46.17 km` avg distance).
  - Bounded Branch-and-Bound split-shipment rate: **`34.0%`** (`1.340` avg shipments, `36.61 km` avg distance) — **`375` shipments saved**, `p95` solve time **`0.289 ms`** (`max = 0.349 ms`).
- **Hot-SKU Sharding (`python -m harness.benchmark_hot_sku`, 1,200 requests @ concurrency 120)**:
  - `/reservations`: `178.4 req/s` (`K=1`, `p95 = 1,913.84 ms`) → **`507.4 req/s`** (`K=16`, `p95 = 474.46 ms`) = **`2.84x` throughput gain**, **`75.2%` p95 latency reduction**.
  - `/checkout`: `80.7 req/s` (`K=1`, `p95 = 3,603.20 ms`) → **`200.5 req/s`** (`K=16`, `p95 = 1,334.53 ms`) = **`2.48x` throughput gain**, **`63.0%` p95 latency reduction**.

---

## Known Limits

1. **Single PostgreSQL Primary**: Provides strict linearizability and zero-oversell without 2PC complexity, but PostgreSQL itself is a single point of failure unless backed by synchronous streaming replication (Patroni/Multi-AZ).
2. **Static Shard Counts**: `shard_count` is assigned at seed time; an unpredicted SKU spiking from normal traffic to flash-sale traffic remains at `K=4` until re-seeded.
3. **Per-Order Sequential Optimization**: Each order optimizes independently without cross-order wave batching; global optimality across simultaneous orders is traded for sub-millisecond checkout latency.
4. **Polling-Based Background Workers**: `expiry_reaper`, `payment_reconciler`, and `saga_crash_recovery` poll every `1 s` using `FOR UPDATE SKIP LOCKED`, adding up to ~1 s tail latency on expiry/recovery.
5. **In-Flight Idempotency Polling**: Concurrent duplicates poll every `40 ms` rather than using PostgreSQL `LISTEN/NOTIFY`.

---

## What I Would Do Next With Another Week

1. **PostgreSQL `LISTEN/NOTIFY` for Idempotency & Instant Saga Wakeup**: Replace `40 ms` polling on in-flight idempotency coalescing and `1 s` worker loops with event-driven wakeups.
2. **Adaptive Hot-SKU Auto-Sharding**: Monitor lock-wait contention and split hot `(sku_id, node_id)` shards online without downtime.
3. **PostgreSQL Partitioned `idempotency_keys` & Archival**: Add TTL-based partition rotation so the idempotency table stays bounded during multi-day flash sales.
4. **OpenTelemetry + Prometheus Metrics**: Export per-step saga latency, shard contention retries, reconciliation queue depth, and split-shipment ratio.
5. **High-Availability Postgres & CI Pipeline**: Add Patroni/pgbouncer HA failover testing and GitHub Actions CI running `pytest` + Docker Compose chaos tests on every push.

---

## Packaging Submission Zip

```bash
git archive --format=zip --output=YashwanthRathi_P1.zip HEAD
```
