"""Level 3 benchmark: measures Hot-SKU throughput gain from sharded stock counters."""

from __future__ import annotations

import asyncio
import json
import sys
import time
from uuid import uuid4

import aiohttp

from harness.generator import seed_via_api
from harness.invariant_checker import DEFAULT_DB_URL, DEFAULT_PAYMENT_URL, check_invariants


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, int(round((pct / 100.0) * (len(sorted_vals) - 1))))
    return round(sorted_vals[idx], 2)


async def _run_hot_sku_phase(
    base_url: str,
    endpoint: str,
    shard_count: int,
    stock_qty: int = 2500,
    total_requests: int = 1200,
    concurrency: int = 120,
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
    connector = aiohttp.TCPConnector(limit=concurrency + 40, limit_per_host=concurrency + 40)
    timeout = aiohttp.ClientTimeout(total=30.0)
    latencies: list[float] = []
    ok_count = 0

    payload = (
        {"items": [{"sku_id": "HOT-SKU", "qty": 1}], "card_token": "always_succeed"}
        if endpoint == "/checkout"
        else {"items": [{"sku_id": "HOT-SKU", "qty": 1}]}
    )

    async with aiohttp.ClientSession(base_url=base_url, connector=connector, timeout=timeout) as session:
        async def one(i: int) -> None:
            nonlocal ok_count
            async with sem:
                t0 = time.perf_counter()
                async with session.post(
                    endpoint,
                    headers={"Idempotency-Key": f"hot-{endpoint}-{shard_count}-{i}-{uuid4().hex[:6]}"},
                    json=payload,
                ) as resp:
                    await resp.read()
                    latencies.append((time.perf_counter() - t0) * 1000.0)
                    if resp.status == 201:
                        ok_count += 1

        t_start = time.perf_counter()
        await asyncio.gather(*(one(i) for i in range(total_requests)))
        elapsed = time.perf_counter() - t_start

    inv = await check_invariants(
        DEFAULT_DB_URL,
        DEFAULT_PAYMENT_URL if endpoint == "/checkout" else None,
        require_zero_reserved=(endpoint == "/checkout"),
    )
    if not inv["passed"]:
        raise AssertionError(f"Invariant failure during hot SKU shard={shard_count}: {inv['errors']}")

    latencies.sort()
    return {
        "endpoint": endpoint,
        "shard_count": shard_count,
        "requests": total_requests,
        "concurrency": concurrency,
        "succeeded": ok_count,
        "elapsed_sec": round(elapsed, 3),
        "throughput_rps": round(total_requests / elapsed, 1),
        "latency_ms": {
            "p50": _percentile(latencies, 50),
            "p95": _percentile(latencies, 95),
            "p99": _percentile(latencies, 99),
        },
    }


async def main() -> None:
    base_url = "http://127.0.0.1:8000"
    res_k1 = await _run_hot_sku_phase(base_url, "/reservations", shard_count=1)
    res_k16 = await _run_hot_sku_phase(base_url, "/reservations", shard_count=16)
    chk_k1 = await _run_hot_sku_phase(base_url, "/checkout", shard_count=1)
    chk_k16 = await _run_hot_sku_phase(base_url, "/checkout", shard_count=16)

    report = {
        "reservations": {
            "unsharded_k1": res_k1,
            "sharded_k16": res_k16,
            "throughput_gain_multiplier": round(res_k16["throughput_rps"] / res_k1["throughput_rps"], 2),
            "p95_reduction_pct": round(
                100.0 * (res_k1["latency_ms"]["p95"] - res_k16["latency_ms"]["p95"]) / max(0.01, res_k1["latency_ms"]["p95"]),
                1,
            ),
        },
        "checkout": {
            "unsharded_k1": chk_k1,
            "sharded_k16": chk_k16,
            "throughput_gain_multiplier": round(chk_k16["throughput_rps"] / chk_k1["throughput_rps"], 2),
            "p95_reduction_pct": round(
                100.0 * (chk_k1["latency_ms"]["p95"] - chk_k16["latency_ms"]["p95"]) / max(0.01, chk_k1["latency_ms"]["p95"]),
                1,
            ),
        },
    }
    print(json.dumps(report, indent=2))
    if report["reservations"]["throughput_gain_multiplier"] <= 1.0 and report["checkout"]["throughput_gain_multiplier"] <= 1.0:
        print("WARNING: Sharded throughput gain <= 1.0x", file=sys.stderr)


if __name__ == "__main__":
    asyncio.run(main())
