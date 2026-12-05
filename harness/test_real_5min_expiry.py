"""Genuine 5-minute (300s) default-TTL reservation expiry test without any API release call."""

from __future__ import annotations

import asyncio
from datetime import datetime
import json
import time
from uuid import uuid4

import httpx

from harness.generator import seed_via_api
from harness.invariant_checker import DEFAULT_DB_URL, DEFAULT_PAYMENT_URL, check_invariants

LB_URL = "http://127.0.0.1:8000"


async def main() -> None:
    await seed_via_api(
        LB_URL,
        {
            "reset": True,
            "nodes": [{"node_id": "W1", "node_type": "WAREHOUSE", "lat": 0.0, "lon": 0.0}],
            "inventory": [{"sku_id": "A", "node_id": "W1", "on_hand": 10, "safety_stock": 0, "shard_count": 4}],
        },
        DEFAULT_PAYMENT_URL,
    )

    async with httpx.AsyncClient(timeout=15.0) as client:
        t0 = time.monotonic()
        # Omit ttl_seconds to strictly verify default 300s configuration
        r = await client.post(
            f"{LB_URL}/reservations",
            headers={"Idempotency-Key": f"real-5m-{uuid4()}"},
            json={"items": [{"sku_id": "A", "qty": 3}]},
        )
        assert r.status_code == 201, r.text
        res_data = r.json()
        res_id = res_data["reservation_id"]
        exp_dt = datetime.fromisoformat(res_data["expires_at"])
        print(f"Created default-TTL reservation {res_id}, expires_at={exp_dt.isoformat()}")

        inv_0 = (await client.get(f"{LB_URL}/inventory/A/W1")).json()
        assert inv_0["available"] == 7 and inv_0["reserved"] == 3, inv_0
        print(f"t=0s: available={inv_0['available']}, reserved={inv_0['reserved']}")

        # Check at t=285s (still active before 300s expiry)
        await asyncio.sleep(285.0)
        inv_285 = (await client.get(f"{LB_URL}/inventory/A/W1")).json()
        assert inv_285["available"] == 7 and inv_285["reserved"] == 3, inv_285
        print(f"t={time.monotonic()-t0:.1f}s: available={inv_285['available']}, reserved={inv_285['reserved']} (still held)")

        # Wait past 300s + expiry sweep interval (~305s total), WITHOUT calling DELETE
        await asyncio.sleep(20.0)
        inv_305 = (await client.get(f"{LB_URL}/inventory/A/W1")).json()
        res_after = (await client.get(f"{LB_URL}/reservations/{res_id}")).json()
        elapsed = time.monotonic() - t0
        print(
            f"t={elapsed:.1f}s: status={res_after['status']}, "
            f"available={inv_305['available']}, reserved={inv_305['reserved']}"
        )
        assert res_after["status"] == "EXPIRED", res_after
        assert inv_305["available"] == 10 and inv_305["reserved"] == 0, inv_305

    inv_check = await check_invariants(DEFAULT_DB_URL, DEFAULT_PAYMENT_URL, require_zero_reserved=True)
    assert inv_check["passed"], inv_check
    print(json.dumps({"real_5min_expiry_passed": True, "elapsed_sec": round(elapsed, 2), "invariants": inv_check}, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
