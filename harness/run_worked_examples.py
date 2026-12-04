"""Automated verification of all 8 worked examples (including real SIGKILL crash recovery)."""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
import time
from uuid import uuid4

import asyncpg
import httpx

from harness.generator import km_to_lat, seed_via_api
from harness.invariant_checker import DEFAULT_DB_URL, DEFAULT_PAYMENT_URL, check_invariants

LB_URL = "http://localhost:8000"
R1_URL = "http://localhost:8001"
R2_URL = "http://localhost:8002"


def _run(cmd: list[str]) -> str:
    proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
    return proc.stdout.strip()


async def _assert_invariants(label: str, zero_res: bool = True) -> None:
    res = await check_invariants(DEFAULT_DB_URL, DEFAULT_PAYMENT_URL, require_zero_reserved=zero_res)
    if not res["passed"]:
        raise AssertionError(f"[{label}] Invariant failed: {res['errors']}")


async def we1_hold_and_expiry() -> None:
    print("Running WE-1: Hold and expiry without API call...")
    await seed_via_api(
        LB_URL,
        {
            "reset": True,
            "nodes": [{"node_id": "W1", "node_type": "WAREHOUSE", "lat": 0.0, "lon": 0.0}],
            "inventory": [{"sku_id": "A", "node_id": "W1", "on_hand": 10, "safety_stock": 0, "shard_count": 4}],
        },
        DEFAULT_PAYMENT_URL,
    )
    async with httpx.AsyncClient(timeout=10.0) as client:
        r = await client.post(
            f"{LB_URL}/reservations",
            headers={"Idempotency-Key": f"we1-{uuid4()}"},
            json={"items": [{"sku_id": "A", "qty": 3}], "ttl_seconds": 3},
        )
        assert r.status_code == 201, r.text
        inv1 = (await client.get(f"{LB_URL}/inventory/A/W1")).json()
        assert inv1["available"] == 7 and inv1["reserved"] == 3, inv1

        # Wait past 3s TTL + 1s reaper cycle WITHOUT calling any release API
        await asyncio.sleep(4.8)
        inv2 = (await client.get(f"{LB_URL}/inventory/A/W1")).json()
        assert inv2["available"] == 10 and inv2["reserved"] == 0, inv2
    await _assert_invariants("WE-1")
    print("  PASS WE-1")


async def we2_last_unit_race() -> None:
    print("Running WE-2: Last-unit race across two replicas...")
    await seed_via_api(
        LB_URL,
        {
            "reset": True,
            "nodes": [{"node_id": "W1", "node_type": "WAREHOUSE", "lat": 0.0, "lon": 0.0}],
            "inventory": [{"sku_id": "B", "node_id": "W1", "on_hand": 1, "safety_stock": 0, "shard_count": 4}],
        },
        DEFAULT_PAYMENT_URL,
    )
    async with httpx.AsyncClient(timeout=15.0) as c1, httpx.AsyncClient(timeout=15.0) as c2:
        go_event = asyncio.Event()
        ready = 0

        async def shoot(client: httpx.AsyncClient, url: str) -> httpx.Response:
            nonlocal ready
            ready += 1
            if ready == 2:
                go_event.set()
            await go_event.wait()
            return await client.post(
                f"{url}/checkout",
                headers={"Idempotency-Key": f"we2-{uuid4()}"},
                json={"items": [{"sku_id": "B", "qty": 1}], "card_token": "always_succeed"},
            )

        r1, r2 = await asyncio.gather(shoot(c1, R1_URL), shoot(c2, R2_URL))
        codes = sorted([r1.status_code, r2.status_code])
        assert codes == [201, 409], f"Expected [201, 409], got {codes}: {r1.text} | {r2.text}"
        err = r1.json() if r1.status_code == 409 else r2.json()
        assert err["error"] == "OUT_OF_STOCK", err

        inv = (await c1.get(f"{LB_URL}/inventory/B/W1")).json()
        assert inv["sold"] == 1 and inv["available"] == 0 and inv["reserved"] == 0, inv
    await _assert_invariants("WE-2")
    print("  PASS WE-2")


async def we3_payment_declined() -> None:
    print("Running WE-3: Payment declined releases reservation...")
    await seed_via_api(
        LB_URL,
        {
            "reset": True,
            "nodes": [{"node_id": "W1", "node_type": "WAREHOUSE", "lat": 0.0, "lon": 0.0}],
            "inventory": [{"sku_id": "A", "node_id": "W1", "on_hand": 5, "safety_stock": 0, "shard_count": 2}],
        },
        DEFAULT_PAYMENT_URL,
    )
    async with httpx.AsyncClient(timeout=10.0) as client:
        res = await client.post(
            f"{LB_URL}/reservations",
            headers={"Idempotency-Key": f"we3-res-{uuid4()}"},
            json={"items": [{"sku_id": "A", "qty": 2}]},
        )
        assert res.status_code == 201
        res_id = res.json()["reservation_id"]

        chk = await client.post(
            f"{LB_URL}/checkout",
            headers={"Idempotency-Key": f"we3-chk-{uuid4()}"},
            json={"reservation_id": res_id, "card_token": "always_decline"},
        )
        assert chk.status_code == 402, chk.text
        data = chk.json()
        assert data["status"] == "PAYMENT_DECLINED" and data["allocations"] == [], data

        inv = (await client.get(f"{LB_URL}/inventory/A/W1")).json()
        assert inv["available"] == 5 and inv["reserved"] == 0 and inv["sold"] == 0, inv
    await _assert_invariants("WE-3")
    print("  PASS WE-3")


async def we4_payment_unknown() -> None:
    print("Running WE-4: Payment unknown (both CHARGED and NOT_CHARGED reconciliation)...")
    await seed_via_api(
        LB_URL,
        {
            "reset": True,
            "nodes": [{"node_id": "W1", "node_type": "WAREHOUSE", "lat": 0.0, "lon": 0.0}],
            "inventory": [{"sku_id": "A", "node_id": "W1", "on_hand": 4, "safety_stock": 0, "shard_count": 2}],
        },
        DEFAULT_PAYMENT_URL,
    )
    async with httpx.AsyncClient(timeout=15.0) as client:
        # Case 4a: timeout_then_charged
        r1 = await client.post(
            f"{LB_URL}/checkout",
            headers={"Idempotency-Key": f"we4a-{uuid4()}"},
            json={"items": [{"sku_id": "A", "qty": 1}], "card_token": "timeout_then_charged"},
        )
        assert r1.status_code == 202 and r1.json()["status"] == "PAYMENT_UNKNOWN", r1.text
        oid1 = r1.json()["order_id"]

        # Immediately: stock must stay reserved, NOT sold or released!
        inv_mid = (await client.get(f"{LB_URL}/inventory/A/W1")).json()
        assert inv_mid["reserved"] == 1 and inv_mid["available"] == 3 and inv_mid["sold"] == 0, inv_mid

        # Case 4b: timeout_then_not_charged
        r2 = await client.post(
            f"{LB_URL}/checkout",
            headers={"Idempotency-Key": f"we4b-{uuid4()}"},
            json={"items": [{"sku_id": "A", "qty": 1}], "card_token": "timeout_then_not_charged"},
        )
        assert r2.status_code == 202 and r2.json()["status"] == "PAYMENT_UNKNOWN", r2.text
        oid2 = r2.json()["order_id"]

        # Poll until reconciler finishes both
        for _ in range(30):
            o1 = (await client.get(f"{LB_URL}/orders/{oid1}")).json()
            o2 = (await client.get(f"{LB_URL}/orders/{oid2}")).json()
            if o1["status"] == "CONFIRMED" and o2["status"] == "PAYMENT_DECLINED":
                break
            await asyncio.sleep(0.5)

        assert o1["status"] == "CONFIRMED", o1
        assert o2["status"] == "PAYMENT_DECLINED", o2
        inv_end = (await client.get(f"{LB_URL}/inventory/A/W1")).json()
        assert inv_end["sold"] == 1 and inv_end["reserved"] == 0 and inv_end["available"] == 3, inv_end
    await _assert_invariants("WE-4")
    print("  PASS WE-4")


async def we5_fewest_shipments() -> None:
    print("Running WE-5: Fewest shipments beats greedy nearest-node-per-line + Explanation API...")
    await seed_via_api(
        LB_URL,
        {
            "reset": True,
            "nodes": [
                {"node_id": "W1", "node_type": "WAREHOUSE", "lat": km_to_lat(10.0), "lon": 0.0},
                {"node_id": "S7", "node_type": "STORE", "lat": km_to_lat(5.0), "lon": 0.0},
                {"node_id": "W2", "node_type": "WAREHOUSE", "lat": km_to_lat(40.0), "lon": 0.0},
            ],
            "inventory": [
                {"sku_id": "A", "node_id": "W1", "on_hand": 1, "safety_stock": 0, "shard_count": 1},
                {"sku_id": "B", "node_id": "W1", "on_hand": 1, "safety_stock": 0, "shard_count": 1},
                {"sku_id": "C", "node_id": "S7", "on_hand": 1, "safety_stock": 0, "shard_count": 1},
                {"sku_id": "A", "node_id": "W2", "on_hand": 1, "safety_stock": 0, "shard_count": 1},
                {"sku_id": "B", "node_id": "W2", "on_hand": 1, "safety_stock": 0, "shard_count": 1},
                {"sku_id": "C", "node_id": "W2", "on_hand": 1, "safety_stock": 0, "shard_count": 1},
            ],
        },
        DEFAULT_PAYMENT_URL,
    )
    async with httpx.AsyncClient(timeout=10.0) as client:
        r = await client.post(
            f"{LB_URL}/checkout",
            headers={"Idempotency-Key": f"we5-{uuid4()}"},
            json={
                "items": [{"sku_id": "A", "qty": 1}, {"sku_id": "B", "qty": 1}, {"sku_id": "C", "qty": 1}],
                "customer_lat": 0.0,
                "customer_lon": 0.0,
                "card_token": "always_succeed",
            },
        )
        assert r.status_code == 201, r.text
        data = r.json()
        assert data["shipments_count"] == 1, data
        assert {a["node_id"] for a in data["allocations"]} == {"W2"}, data

        expl = (await client.get(f"{LB_URL}/orders/{data['order_id']}/allocation-explanation")).json()
        assert expl["explanation"]["summary"]["shipments_saved_vs_greedy"] == 1, expl
    await _assert_invariants("WE-5")
    print("  PASS WE-5")


async def we6_safety_stock() -> None:
    print("Running WE-6: Safety stock strictly protected...")
    await seed_via_api(
        LB_URL,
        {
            "reset": True,
            "nodes": [
                {"node_id": "S7", "node_type": "STORE", "lat": km_to_lat(2.0), "lon": 0.0},
                {"node_id": "W2", "node_type": "WAREHOUSE", "lat": km_to_lat(20.0), "lon": 0.0},
            ],
            "inventory": [
                {"sku_id": "A", "node_id": "S7", "on_hand": 3, "safety_stock": 2, "shard_count": 1},
                {"sku_id": "A", "node_id": "W2", "on_hand": 2, "safety_stock": 0, "shard_count": 1},
            ],
        },
        DEFAULT_PAYMENT_URL,
    )
    async with httpx.AsyncClient(timeout=10.0) as client:
        r = await client.post(
            f"{LB_URL}/checkout",
            headers={"Idempotency-Key": f"we6-{uuid4()}"},
            json={"items": [{"sku_id": "A", "qty": 2}], "card_token": "always_succeed"},
        )
        assert r.status_code == 201, r.text
        data = r.json()
        assert {a["node_id"] for a in data["allocations"]} == {"W2"}, data
        s7 = (await client.get(f"{LB_URL}/inventory/A/S7")).json()
        assert s7["available"] == 1 and s7["sold"] == 0, s7
    await _assert_invariants("WE-6")
    print("  PASS WE-6")


async def we7_concurrent_idempotent_replay() -> None:
    print("Running WE-7: Concurrent in-flight Idempotency-Key coalescing...")
    await seed_via_api(
        LB_URL,
        {
            "reset": True,
            "nodes": [{"node_id": "W1", "node_type": "WAREHOUSE", "lat": 0.0, "lon": 0.0}],
            "inventory": [{"sku_id": "A", "node_id": "W1", "on_hand": 5, "safety_stock": 0, "shard_count": 4}],
        },
        DEFAULT_PAYMENT_URL,
    )
    key = f"k-77-{uuid4()}"
    payload = {"items": [{"sku_id": "A", "qty": 1}], "card_token": "slow_succeed_800ms"}

    async with httpx.AsyncClient(timeout=20.0) as c1, httpx.AsyncClient(timeout=20.0) as c2:
        t1 = asyncio.create_task(c1.post(f"{R1_URL}/checkout", headers={"Idempotency-Key": key}, json=payload))
        await asyncio.sleep(0.15)  # Retry arrives WHILE first call is still running inside payment!
        t2 = asyncio.create_task(c2.post(f"{R2_URL}/checkout", headers={"Idempotency-Key": key}, json=payload))
        r1, r2 = await asyncio.gather(t1, t2)

        assert r1.status_code == 201 and r2.status_code == 201, (r1.status_code, r2.status_code)
        assert r1.json()["order_id"] == r2.json()["order_id"], (r1.json(), r2.json())

        inv = (await c1.get(f"{LB_URL}/inventory/A/W1")).json()
        assert inv["sold"] == 1 and inv["available"] == 4, inv
    await _assert_invariants("WE-7")
    print("  PASS WE-7")


async def we8_crash_mid_saga_sigkill() -> None:
    print("Running WE-8: SIGKILL replica mid-saga after payment succeeds...")
    await seed_via_api(
        LB_URL,
        {
            "reset": True,
            "nodes": [{"node_id": "W1", "node_type": "WAREHOUSE", "lat": 0.0, "lon": 0.0}],
            "inventory": [{"sku_id": "A", "node_id": "W1", "on_hand": 2, "safety_stock": 0, "shard_count": 2}],
        },
        DEFAULT_PAYMENT_URL,
    )

    api1_cid = _run(["docker", "compose", "ps", "-q", "api-1"])
    assert api1_cid, "api-1 container not found"

    idem_key = f"we8-{uuid4()}"

    async def send_slow_alloc() -> httpx.Response | Exception:
        try:
            async with httpx.AsyncClient(timeout=20.0) as client:
                return await client.post(
                    f"{R1_URL}/checkout",
                    headers={
                        "Idempotency-Key": idem_key,
                        "X-Chaos-Pause-After-Payment-Ms": "4000",
                    },
                    json={"items": [{"sku_id": "A", "qty": 1}], "card_token": "always_succeed"},
                )
        except Exception as exc:
            return exc

    req_task = asyncio.create_task(send_slow_alloc())

    # Poll Postgres directly until order enters PAYMENT_SUCCEEDED on api-1, then kill -9!
    conn = await asyncpg.connect(DEFAULT_DB_URL)
    order_id = None
    try:
        for _ in range(100):
            row = await conn.fetchrow("SELECT id, status FROM orders ORDER BY created_at DESC LIMIT 1")
            if row and row["status"] == "PAYMENT_SUCCEEDED":
                order_id = row["id"]
                break
            await asyncio.sleep(0.05)
        assert order_id is not None, "Order never reached PAYMENT_SUCCEEDED before kill"

        _run(["docker", "kill", "--signal=SIGKILL", api1_cid])
        mid = await conn.fetchrow("SELECT status FROM orders WHERE id = $1", order_id)
        assert mid["status"] == "PAYMENT_SUCCEEDED", mid
        await req_task  # Expected connection drop when api-1 dies

        # Wait for api-2 to detect expired 5s saga lease and complete allocation!
        final_status = None
        for _ in range(30):
            cur = await conn.fetchrow("SELECT status FROM orders WHERE id = $1", order_id)
            if cur["status"] == "CONFIRMED":
                final_status = cur["status"]
                break
            await asyncio.sleep(0.5)
        assert final_status == "CONFIRMED", f"api-2 did not recover saga: {cur}"
    finally:
        await conn.close()
        # Restart api-1 cleanly so cluster is healthy again
        _run(["docker", "compose", "start", "api-1"])
        async with httpx.AsyncClient(timeout=5.0) as hc:
            for _ in range(30):
                try:
                    hr = await hc.get(f"{R1_URL}/health")
                    if hr.status_code == 200:
                        break
                except Exception:
                    pass
                await asyncio.sleep(0.5)

    # Also verify idempotent replay on api-2 after recovery returns exact 201 CONFIRMED!
    async with httpx.AsyncClient(timeout=10.0) as client:
        replay = await client.post(
            f"{R2_URL}/checkout",
            headers={"Idempotency-Key": idem_key},
            json={"items": [{"sku_id": "A", "qty": 1}], "card_token": "always_succeed"},
        )
        assert replay.status_code == 201 and replay.json()["order_id"] == str(order_id), replay.text

    await _assert_invariants("WE-8")
    print("  PASS WE-8")


async def main() -> None:
    t0 = time.perf_counter()
    await we1_hold_and_expiry()
    await we2_last_unit_race()
    await we3_payment_declined()
    await we4_payment_unknown()
    await we5_fewest_shipments()
    await we6_safety_stock()
    await we7_concurrent_idempotent_replay()
    await we8_crash_mid_saga_sigkill()
    print(f"\nALL 8 WORKED EXAMPLES PASSED in {time.perf_counter() - t0:.2f}s")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as exc:
        print(f"FAILED: {exc}", file=sys.stderr)
        raise
