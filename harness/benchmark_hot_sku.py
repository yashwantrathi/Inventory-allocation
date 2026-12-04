"""Level 3 benchmark: measures Hot-SKU throughput gain from sharded stock counters."""

from __future__ import annotations

import asyncio
import json
import sys
import time
from uuid import uuid4

import httpx

from harness.generator import seed_via_api
from harness.invariant_checker import DEFAULT_DB_URL, DEFAULT_PAYMENT_URL, check_invariants


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, int(round((pct / 100.0) * (len(sorted_vals) - 1))))
    return round(sorted_vals[idx], 2)


async def _run_hot_sku_phase(
    base_url: str,
    shard_count: int,
    stock_qty: int = 2000,
    total_requests: int = 1000,
    concurrency: int = 100,
) -> dict:
    await seed_via_api(
        base_url,
        {
            "reset": True,
            "nodes": [{"node_id": "W1", "node_type": "WAREHOUSE", "lat": 12.97, "lon": 77.59}],
            "inventory": [
                {
                    "sku_id": "HOT-SKU",
                    "node_id": "W1",
                    "on_hand": stock_qty,
                    "safety_stock": 0,
                    "shard_count": shard_count,
                }
            ],
        },
        DEFAULT_PAYMENT_URL,
    )

    sem = asyncio.Semaphore(concurrency)
    limits = httpx.Limits(max_connections=concurrency + 20, max_keepalive_connections=concurrency)
    latencies: list[float] = []
    ok_count = 0

    async with httpx.AsyncClient(timeout=20.0, limits=limits) as client:
        async def one(i: int) -> None:
            nonlocal ok_count
            async with sem:
                t0 = time.perf_counter()
                r = await client.post(
                    f"{base_url}/checkout",
                    headers={"Idempotency-Key": f"hot-{shard_count}-{i}-{uuid4().hex[:6]}"},
                    json={"items": [{"sku_id": "HOT-SKU", "qty": 1}], "card_token": "always_succeed"},
                )
                latencies.append((time.perf_counter() - t0) * 1000.0)
                if r.status_code == 201:
                    ok_count += 1

        t_start = time.perf_counter()
        await asyncio.gather(*(one(i) for i in range(total_requests)))
        elapsed = time.perf_counter() - t_start

    inv = await check_invariants(DEFAULT_DB_URL, DEFAULT_PAYMENT_URL, require_zero_reserved=True)
    if not inv["passed"]:
        raise AssertionError(f"Invariant failure during hot SKU shard={shard_count}: {inv['errors']}")

    latencies.sort()
    return {
        "shard_count": shard_count,
        "requests": total_requests,
        "concurrency": concurrency,
        "confirmed": ok_count,
        "elapsed_sec": round(elapsed, 3),
        "throughput_rps": round(total_requests / elapsed, 1),
        "latency_ms": {
            "p50": _percentile(latencies, 50),
            "p95": _percentile(latencies, 95),
            "p99": _percentile(latencies, 99),
        },
    }


async def main() -> None:
    base_url = "http://localhost:8000"
    r1 = await _run_hot_sku_phase(base_url, shard_count=1)
    r16 = await _run_hot_sku_phase(base_url, shard_count=16)
    gain = round(r16["throughput_rps"] / r1["throughput_rps"], 2)
    report = {
        "unsharded_k1": r1,
        "sharded_k16": r16,
        "throughput_gain_multiplier": gain,
        "p95_reduction_pct": round(
            100.0 * (r1["latency_ms"]["p95"] - r16["latency_ms"]["p95"]) / max(0.01, r1["latency_ms"]["p95"]),
            1,
        ),
    }
    print(json.dumps(report, indent=2))
    if gain <= 1.0:
        print("WARNING: Sharded throughput gain <= 1.0x under current concurrency", file=sys.stderr)


if __name__ == "__main__":
    asyncio.run(main())
