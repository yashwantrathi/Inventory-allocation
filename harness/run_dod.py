"""Definition of Done load, chaos (SIGKILL), idempotency replay, and invariant runner."""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import subprocess
import sys
import time
from uuid import uuid4

import aiohttp
import asyncpg

from harness.generator import generate_flash_sale_dataset, seed_via_api
from harness.invariant_checker import DEFAULT_DB_URL, DEFAULT_PAYMENT_URL, check_invariants


def _run(cmd: list[str]) -> str:
    return subprocess.run(cmd, capture_output=True, text=True, check=True).stdout.strip()


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, int(round((pct / 100.0) * (len(sorted_vals) - 1))))
    return round(sorted_vals[idx], 2)


async def run_dod(
    base_url: str = "http://127.0.0.1:8000",
    total_checkouts: int = 5000,
    concurrency: int = 120,
    replay_sample: int = 500,
    kill_replica_mid_run: bool = True,
    kill_service: str = "api-1",
    abandoned_reservations: int = 40,
    abandoned_ttl_seconds: int = 8,
    post_kill_wait_sec: int = 0,
) -> dict:
    rng = random.Random(2026)
    dataset = generate_flash_sale_dataset(seed=2026, target_sellable_units=1200)
    await seed_via_api(base_url, dataset, DEFAULT_PAYMENT_URL)
    print(f"Seeded {dataset['metadata']}")

    skus = [f"SKU-{i:03d}" for i in range(1, 51)]
    hot_skus = skus[:5]
    center_lat, center_lon = 12.9716, 77.5946

    requests_spec: list[tuple[str, dict]] = []
    for i in range(total_checkouts):
        n_lines = rng.choices([1, 2, 3], weights=[0.6, 0.25, 0.15])[0]
        picked_skus: set[str] = set()
        items = []
        while len(picked_skus) < n_lines:
            sku = rng.choice(hot_skus) if rng.random() < 0.35 else rng.choice(skus)
            if sku not in picked_skus:
                picked_skus.add(sku)
                items.append({"sku_id": sku, "qty": 1})

        payload = {
            "items": items,
            "customer_lat": round(center_lat + rng.uniform(-0.3, 0.3), 6),
            "customer_lon": round(center_lon + rng.uniform(-0.3, 0.3), 6),
            "amount_cents": 2500 * len(items),
            "card_token": "default",
        }
        requests_spec.append((f"dod-{i}-{uuid4().hex[:8]}", payload))

    sem = asyncio.Semaphore(concurrency)
    connector = aiohttp.TCPConnector(limit=concurrency + 40, limit_per_host=concurrency + 40)
    timeout = aiohttp.ClientTimeout(total=35.0)
    latencies_ms: list[float] = []
    status_counts: dict[str, int] = {}
    recorded_outcomes: list[tuple[str, dict, int, dict]] = []
    unknown_order_ids: list[str] = []
    abandoned_res_ids: list[str] = []
    transport_errors = 0
    in_flight = 0
    max_in_flight = 0
    in_flight_samples: list[int] = []
    kill_wall_time: float | None = None

    kill_cid = _run(["docker", "compose", "ps", "-q", kill_service]) if kill_replica_mid_run else ""

    async with aiohttp.ClientSession(base_url=base_url, connector=connector, timeout=timeout) as session:
        async def fire_one(key: str, payload: dict) -> None:
            nonlocal transport_errors, in_flight, max_in_flight
            async with sem:
                in_flight += 1
                if in_flight > max_in_flight:
                    max_in_flight = in_flight
                in_flight_samples.append(in_flight)
                t_start = time.perf_counter()
                try:
                    async with session.post(
                        "/checkout",
                        headers={"Idempotency-Key": key},
                        json=payload,
                    ) as resp:
                        body_bytes = await resp.read()
                        latencies_ms.append((time.perf_counter() - t_start) * 1000.0)
                        sc = str(resp.status)
                        status_counts[sc] = status_counts.get(sc, 0) + 1
                        if resp.status in (201, 202, 402, 409, 503):
                            parsed = json.loads(body_bytes)
                            recorded_outcomes.append((key, payload, resp.status, parsed))
                            if resp.status == 202 and parsed.get("order_id"):
                                unknown_order_ids.append(parsed["order_id"])
                except Exception:
                    transport_errors += 1
                finally:
                    in_flight -= 1

        async def killer() -> None:
            nonlocal kill_wall_time
            await asyncio.sleep(1.5)
            if kill_cid:
                print(f"Injecting mid-run SIGKILL on {kill_service} ({kill_cid[:12]})...")
                _run(["docker", "kill", "--signal=SIGKILL", kill_cid])
                kill_wall_time = time.monotonic()

        async def fire_abandoned_hold(idx: int) -> None:
            sku = rng.choice(skus)
            try:
                async with session.post(
                    "/reservations",
                    headers={"Idempotency-Key": f"dod-abandoned-{idx}-{uuid4().hex[:6]}"},
                    json={"items": [{"sku_id": sku, "qty": 1}], "ttl_seconds": abandoned_ttl_seconds},
                ) as resp:
                    body = await resp.json()
                    if resp.status == 201 and body.get("reservation_id"):
                        abandoned_res_ids.append(body["reservation_id"])
            except Exception:
                pass

        t0 = time.perf_counter()
        tasks = [asyncio.create_task(fire_one(k, p)) for k, p in requests_spec]
        for idx in range(abandoned_reservations):
            tasks.append(asyncio.create_task(fire_abandoned_hold(idx)))
        if kill_replica_mid_run and api1_cid:
            tasks.append(asyncio.create_task(killer()))
        await asyncio.gather(*tasks)
        elapsed_burst = time.perf_counter() - t0

        # Wait for all PAYMENT_UNKNOWN, crashed sagas, AND abandoned reservations to settle to 0 reserved
        conn = await asyncpg.connect(DEFAULT_DB_URL)
        try:
            for _ in range(120):
                pending = await conn.fetchval(
                    """
                    SELECT COUNT(*) FROM orders
                    WHERE status IN ('PAYMENT_PENDING', 'PAYMENT_SUCCEEDED', 'PAYMENT_UNKNOWN')
                    """
                )
                res_left = await conn.fetchval("SELECT COALESCE(SUM(reserved), 0) FROM inventory_shards")
                if pending == 0 and res_left == 0:
                    break
                await asyncio.sleep(0.5)
            orders_before_replay = await conn.fetchval("SELECT COUNT(*) FROM orders")
        finally:
            await conn.close()

        # Replay 500 random idempotency keys and verify identical responses + zero new orders & charges
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10.0)) as pay_session:
            async with pay_session.get(f"{DEFAULT_PAYMENT_URL}/stats") as ps_before_resp:
                ps_before = await ps_before_resp.json()
            charges_before_replay = int(ps_before["total_attempts"])

            sample = rng.sample(recorded_outcomes, k=min(replay_sample, len(recorded_outcomes)))
            replay_mismatches = 0
            for key, payload, expected_code, expected_body in sample:
                async with session.post(
                    "/checkout",
                    headers={"Idempotency-Key": key},
                    json=payload,
                ) as r:
                    got_body = await r.json()
                    if r.status != expected_code or got_body != expected_body:
                        replay_mismatches += 1
                        print(
                            f"Replay mismatch for {key}: expected=({expected_code}, {expected_body}) "
                            f"got=({r.status}, {got_body})"
                        )

            async with pay_session.get(f"{DEFAULT_PAYMENT_URL}/stats") as ps_after_resp:
                ps_after = await ps_after_resp.json()
            charges_after_replay = int(ps_after["total_attempts"])

    # If full post-kill wait requested (e.g. 360s = 6 min), wait cleanly BEFORE checking final zero reserved
    post_kill_elapsed = 0.0
    if kill_replica_mid_run and kill_wall_time is not None and post_kill_wait_sec > 0:
        remaining_wait = post_kill_wait_sec - (time.monotonic() - kill_wall_time)
        if remaining_wait > 0:
            print(f"Waiting remaining {remaining_wait:.1f}s to complete full {post_kill_wait_sec}s post-SIGKILL soak...")
            await asyncio.sleep(remaining_wait)
        post_kill_elapsed = round(time.monotonic() - kill_wall_time, 2)
    elif kill_wall_time is not None:
        post_kill_elapsed = round(time.monotonic() - kill_wall_time, 2)

    # Audit FAILED orders (prove gateway never charged), PAYMENT_UNKNOWN transitions, and abandoned holds
    failed_orders_audit: list[dict] = []
    unknown_final_breakdown: dict[str, int] = {}
    abandoned_expired_count = 0

    conn = await asyncpg.connect(DEFAULT_DB_URL)
    try:
        orders_after_replay = await conn.fetchval("SELECT COUNT(*) FROM orders")
        if abandoned_res_ids:
            abandoned_expired_count = int(
                await conn.fetchval(
                    "SELECT COUNT(*) FROM reservations WHERE id = ANY($1::UUID[]) AND status = 'EXPIRED'",
                    abandoned_res_ids,
                )
            )
        failed_rows = await conn.fetch(
            """
            SELECT o.id::TEXT AS order_id, o.payment_idempotency_key, o.payment_error,
                   r.status AS res_status,
                   (SELECT COUNT(*) FROM allocations a WHERE a.order_id = o.id)::INT AS alloc_cnt
            FROM orders o
            JOIN reservations r ON r.id = o.reservation_id
            WHERE o.status = 'FAILED'
            ORDER BY o.created_at ASC
            """
        )
        unknown_rows = []
        if unknown_order_ids:
            unknown_rows = await conn.fetch(
                """
                SELECT o.id::TEXT AS order_id, o.status, o.payment_idempotency_key,
                       r.status AS res_status,
                       (SELECT COUNT(*) FROM allocations a WHERE a.order_id = o.id)::INT AS alloc_cnt
                FROM orders o
                JOIN reservations r ON r.id = o.reservation_id
                WHERE o.id = ANY($1::UUID[])
                """,
                unknown_order_ids,
            )
    finally:
        await conn.close()

    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10.0)) as audit_http:
        for fr in failed_rows:
            pk = fr["payment_idempotency_key"]
            async with audit_http.get(f"{DEFAULT_PAYMENT_URL}/charges/{pk}") as gr:
                gw_st = "NOT_FOUND_404" if gr.status == 404 else (await gr.json()).get("status", f"HTTP_{gr.status}")
            failed_orders_audit.append(
                {
                    "order_id": fr["order_id"],
                    "payment_key": pk,
                    "gateway_state": gw_st,
                    "res_status": fr["res_status"],
                    "alloc_cnt": fr["alloc_cnt"],
                    "payment_error": fr["payment_error"],
                }
            )
        for ur in unknown_rows:
            pk = ur["payment_idempotency_key"]
            async with audit_http.get(f"{DEFAULT_PAYMENT_URL}/charges/{pk}") as gr:
                gw_st = "NOT_FOUND_404" if gr.status == 404 else (await gr.json()).get("status", f"HTTP_{gr.status}")
            bucket = f"{ur['status']}/{gw_st}/{ur['res_status']}"
            unknown_final_breakdown[bucket] = unknown_final_breakdown.get(bucket, 0) + 1

    inv_report = await check_invariants(
        DEFAULT_DB_URL,
        DEFAULT_PAYMENT_URL,
        require_zero_reserved=True,
    )

    if kill_replica_mid_run and kill_cid:
        _run(["docker", "compose", "start", kill_service])
        health_port = 8001 if kill_service == "api-1" else 8002
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=3.0)) as hc:
            for _ in range(30):
                try:
                    async with hc.get(f"http://127.0.0.1:{health_port}/health") as hr:
                        if hr.status == 200:
                            break
                except Exception:
                    pass
                await asyncio.sleep(0.4)

    latencies_ms.sort()
    summary = {
        "total_checkouts": total_checkouts,
        "kill_service": kill_service if kill_replica_mid_run else None,
        "post_kill_wait_elapsed_sec": post_kill_elapsed,
        "max_in_flight_checkouts": max_in_flight,
        "avg_in_flight_checkouts": round(sum(in_flight_samples) / max(1, len(in_flight_samples)), 1),
        "abandoned_reservations_mixed": abandoned_reservations,
        "abandoned_created_count": len(abandoned_res_ids),
        "abandoned_expired_count": abandoned_expired_count,
        "burst_duration_sec": round(elapsed_burst, 2),
        "throughput_rps": round(total_checkouts / elapsed_burst, 1),
        "latency_ms": {
            "p50": _percentile(latencies_ms, 50),
            "p95": _percentile(latencies_ms, 95),
            "p99": _percentile(latencies_ms, 99),
        },
        "http_status_counts": status_counts,
        "sigkill_interrupted_sockets": transport_errors,
        "replayed_keys": len(sample),
        "replay_mismatches": replay_mismatches,
        "orders_before_replay": orders_before_replay,
        "orders_after_replay": orders_after_replay,
        "charges_before_replay": charges_before_replay,
        "charges_after_replay": charges_after_replay,
        "new_charges_on_replay": charges_after_replay - charges_before_replay,
        "failed_orders_audit": failed_orders_audit,
        "unknown_initial_202_count": len(unknown_order_ids),
        "unknown_final_breakdown": unknown_final_breakdown,
        "invariants": inv_report,
    }
    print(json.dumps(summary, indent=2))

    if (
        replay_mismatches > 0
        or orders_after_replay != orders_before_replay
        or charges_after_replay != charges_before_replay
        or not inv_report["passed"]
    ):
        sys.exit(1)
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run P1 Definition-of-Done load + chaos harness")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--count", type=int, default=5000)
    parser.add_argument("--concurrency", type=int, default=120)
    parser.add_argument("--replays", type=int, default=500)
    parser.add_argument("--abandoned", type=int, default=40)
    parser.add_argument("--abandoned-ttl", type=int, default=8)
    parser.add_argument("--kill-service", default="api-1", choices=["api-1", "api-2"])
    parser.add_argument("--post-kill-wait-sec", type=int, default=0)
    parser.add_argument("--no-kill", action="store_true")
    args = parser.parse_args()

    asyncio.run(
        run_dod(
            base_url=args.base_url,
            total_checkouts=args.count,
            concurrency=args.concurrency,
            replay_sample=args.replays,
            kill_replica_mid_run=not args.no_kill,
            kill_service=args.kill_service,
            abandoned_reservations=args.abandoned,
            abandoned_ttl_seconds=args.abandoned_ttl,
            post_kill_wait_sec=args.post_kill_wait_sec,
        )
    )
