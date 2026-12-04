"""Adversarial test suite covering Phase 3-7 edge cases against live Docker stack."""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
import time
from uuid import UUID, uuid4

import asyncpg
import httpx

from app.payment_client import close_payment_client, init_payment_client
from app.saga import _compensate_order
from app.workers import reconcile_unknown_payments_once, sweep_expired_reservations_once
from harness.generator import seed_via_api
from harness.invariant_checker import DEFAULT_DB_URL, DEFAULT_PAYMENT_URL, check_invariants

LB_URL = "http://127.0.0.1:8000"
R1_URL = "http://127.0.0.1:8001"
R2_URL = "http://127.0.0.1:8002"


def _run(cmd: list[str]) -> str:
    return subprocess.run(cmd, capture_output=True, text=True, check=True).stdout.strip()


async def _wait_healthy(url: str) -> None:
    async with httpx.AsyncClient(timeout=5.0) as client:
        for _ in range(40):
            try:
                r = await client.get(f"{url}/health")
                if r.status_code == 200:
                    return
            except Exception:
                pass
            await asyncio.sleep(0.4)
    raise RuntimeError(f"Service {url} failed to become healthy")


async def _assert_invariants(label: str, zero_res: bool = True) -> None:
    res = await check_invariants(DEFAULT_DB_URL, DEFAULT_PAYMENT_URL, require_zero_reserved=zero_res)
    if not res["passed"]:
        raise AssertionError(f"[{label}] Invariant failure: {res['errors']}")


async def test_1_expired_reservation_checkout() -> None:
    print("Test 1: Checkout on expired reservation returns 409 RESERVATION_EXPIRED and never charges...")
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
        r = await client.post(
            f"{LB_URL}/reservations",
            headers={"Idempotency-Key": f"t1-res-{uuid4()}"},
            json={"items": [{"sku_id": "A", "qty": 2}], "ttl_seconds": 1},
        )
        assert r.status_code == 201, r.text
        res_id = r.json()["reservation_id"]
        await asyncio.sleep(2.4)  # Expired + swept

        chk = await client.post(
            f"{LB_URL}/checkout",
            headers={"Idempotency-Key": f"t1-chk-{uuid4()}"},
            json={"reservation_id": res_id, "card_token": "always_succeed"},
        )
        assert chk.status_code == 409, chk.text
        assert chk.json()["error"] in ("RESERVATION_EXPIRED", "RESERVATION_NOT_ACTIVE"), chk.text

        pstats = (await client.get(f"{DEFAULT_PAYMENT_URL}/stats")).json()
        assert pstats["total_attempts"] == 0, pstats
        inv = (await client.get(f"{LB_URL}/inventory/A/W1")).json()
        assert inv["available"] == 5 and inv["reserved"] == 0 and inv["sold"] == 0, inv
    await _assert_invariants("Test 1")
    print("  PASS Test 1")


async def test_2_expiry_vs_checkout_delete_race() -> None:
    print("Test 2: Expiry vs checkout/delete race cannot double-release stock...")
    await seed_via_api(
        LB_URL,
        {
            "reset": True,
            "nodes": [{"node_id": "W1", "node_type": "WAREHOUSE", "lat": 0.0, "lon": 0.0}],
            "inventory": [{"sku_id": "A", "node_id": "W1", "on_hand": 20, "safety_stock": 0, "shard_count": 4}],
        },
        DEFAULT_PAYMENT_URL,
    )
    async with httpx.AsyncClient(timeout=15.0) as c1, httpx.AsyncClient(timeout=15.0) as c2:
        res_ids = []
        for i in range(10):
            r = await c1.post(
                f"{LB_URL}/reservations",
                headers={"Idempotency-Key": f"t2-res-{i}-{uuid4()}"},
                json={"items": [{"sku_id": "A", "qty": 2}], "ttl_seconds": 2},
            )
            assert r.status_code == 201
            res_ids.append(r.json()["reservation_id"])

        # Wait right up to the 2s expiry boundary, then race checkout (R1) vs delete (R2) vs reaper
        await asyncio.sleep(1.95)
        tasks = []
        for rid in res_ids:
            tasks.append(
                c1.post(
                    f"{R1_URL}/checkout",
                    headers={"Idempotency-Key": f"t2-chk-{rid}"},
                    json={"reservation_id": rid, "card_token": "always_succeed"},
                )
            )
            tasks.append(
                c2.delete(
                    f"{R2_URL}/reservations/{rid}",
                    headers={"Idempotency-Key": f"t2-del-{rid}"},
                )
            )
        await asyncio.gather(*tasks)
        await asyncio.sleep(2.0)  # Let any lingering expiries finish

    await _assert_invariants("Test 2", zero_res=True)
    print("  PASS Test 2")


async def test_3_expiry_after_container_restart() -> None:
    print("Test 3: Reservation expiry completes automatically across replica container restarts...")
    await seed_via_api(
        LB_URL,
        {
            "reset": True,
            "nodes": [{"node_id": "W1", "node_type": "WAREHOUSE", "lat": 0.0, "lon": 0.0}],
            "inventory": [{"sku_id": "A", "node_id": "W1", "on_hand": 6, "safety_stock": 0, "shard_count": 2}],
        },
        DEFAULT_PAYMENT_URL,
    )
    async with httpx.AsyncClient(timeout=10.0) as client:
        r = await client.post(
            f"{LB_URL}/reservations",
            headers={"Idempotency-Key": f"t3-res-{uuid4()}"},
            json={"items": [{"sku_id": "A", "qty": 4}], "ttl_seconds": 5},
        )
        assert r.status_code == 201
        res_id = r.json()["reservation_id"]

    _run(["docker", "compose", "restart", "api-1", "api-2"])
    await _wait_healthy(R1_URL)
    await _wait_healthy(R2_URL)
    await asyncio.sleep(4.0)

    async with httpx.AsyncClient(timeout=10.0) as client:
        res = (await client.get(f"{LB_URL}/reservations/{res_id}")).json()
        assert res["status"] == "EXPIRED", res
        inv = (await client.get(f"{LB_URL}/inventory/A/W1")).json()
        assert inv["available"] == 6 and inv["reserved"] == 0, inv
    await _assert_invariants("Test 3", zero_res=True)
    print("  PASS Test 3")


async def test_4_and_5_repeated_reconciliation_and_compensation() -> None:
    print("Test 4 & 5: Repeated reconciliation and repeated saga compensation are idempotent...")
    await seed_via_api(
        LB_URL,
        {
            "reset": True,
            "nodes": [{"node_id": "W1", "node_type": "WAREHOUSE", "lat": 0.0, "lon": 0.0}],
            "inventory": [{"sku_id": "A", "node_id": "W1", "on_hand": 5, "safety_stock": 0, "shard_count": 2}],
        },
        DEFAULT_PAYMENT_URL,
    )
    async with httpx.AsyncClient(timeout=15.0) as client:
        r_chg = await client.post(
            f"{LB_URL}/checkout",
            headers={"Idempotency-Key": f"t4-chg-{uuid4()}"},
            json={"items": [{"sku_id": "A", "qty": 1}], "card_token": "timeout_then_charged"},
        )
        assert r_chg.status_code == 202
        oid_chg = UUID(r_chg.json()["order_id"])

        r_dec = await client.post(
            f"{LB_URL}/checkout",
            headers={"Idempotency-Key": f"t5-dec-{uuid4()}"},
            json={"items": [{"sku_id": "A", "qty": 2}], "card_token": "always_decline"},
        )
        assert r_dec.status_code == 402
        oid_dec = UUID(r_dec.json()["order_id"])
        res_dec = UUID(r_dec.json()["reservation_id"])

        # Wait for reconciler to resolve oid_chg
        for _ in range(25):
            o = (await client.get(f"{LB_URL}/orders/{oid_chg}")).json()
            if o["status"] == "CONFIRMED":
                break
            await asyncio.sleep(0.4)
        assert o["status"] == "CONFIRMED", o

    # Force repeated direct reconciliation & repeated _compensate_order calls
    pool = await asyncpg.create_pool(DEFAULT_DB_URL, min_size=2, max_size=5)
    await init_payment_client()
    try:
        # Even if next_reconcile_at is reset artificially, confirmed order stays untouched
        for _ in range(3):
            await reconcile_unknown_payments_once(pool)
            await sweep_expired_reservations_once(pool)

        # Call _compensate_order twice on an already-released order
        async with pool.acquire() as conn:
            async with conn.transaction():
                await _compensate_order(conn, oid_dec, res_dec, "PAYMENT_DECLINED", "repeat_1")
            async with conn.transaction():
                await _compensate_order(conn, oid_dec, res_dec, "PAYMENT_DECLINED", "repeat_2")
    finally:
        await close_payment_client()
        await pool.close()

    await _assert_invariants("Test 4 & 5", zero_res=True)
    print("  PASS Test 4 & 5")


async def test_6_sigkill_payment_pending_before_gateway() -> None:
    print("Test 6: SIGKILL during PAYMENT_PENDING before gateway call recovers to FAILED with 0 charges...")
    await seed_via_api(
        LB_URL,
        {
            "reset": True,
            "nodes": [{"node_id": "W1", "node_type": "WAREHOUSE", "lat": 0.0, "lon": 0.0}],
            "inventory": [{"sku_id": "A", "node_id": "W1", "on_hand": 3, "safety_stock": 0, "shard_count": 2}],
        },
        DEFAULT_PAYMENT_URL,
    )
    api1_cid = _run(["docker", "compose", "ps", "-q", "api-1"])
    idem_key = f"t6-{uuid4()}"

    async def shoot() -> None:
        try:
            async with httpx.AsyncClient(timeout=15.0) as client:
                await client.post(
                    f"{R1_URL}/checkout",
                    headers={
                        "Idempotency-Key": idem_key,
                        "X-Chaos-Pause-Before-Payment-Ms": "4000",
                    },
                    json={"items": [{"sku_id": "A", "qty": 1}], "card_token": "always_succeed"},
                )
        except Exception:
            pass

    task = asyncio.create_task(shoot())
    conn = await asyncpg.connect(DEFAULT_DB_URL)
    try:
        order_id = None
        for _ in range(80):
            row = await conn.fetchrow("SELECT id, status FROM orders ORDER BY created_at DESC LIMIT 1")
            if row and row["status"] == "PAYMENT_PENDING":
                order_id = row["id"]
                break
            await asyncio.sleep(0.05)
        assert order_id is not None

        _run(["docker", "kill", "--signal=SIGKILL", api1_cid])
        await task

        final_row = None
        for _ in range(30):
            cur = await conn.fetchrow("SELECT status, payment_error FROM orders WHERE id = $1", order_id)
            if cur["status"] in ("FAILED", "PAYMENT_DECLINED", "CONFIRMED"):
                final_row = cur
                break
            await asyncio.sleep(0.5)
        assert final_row is not None and final_row["status"] == "FAILED", final_row
    finally:
        await conn.close()
        _run(["docker", "compose", "start", "api-1"])
        await _wait_healthy(R1_URL)

    async with httpx.AsyncClient(timeout=10.0) as client:
        pstats = (await client.get(f"{DEFAULT_PAYMENT_URL}/stats")).json()
        assert pstats["total_attempts"] == 0, pstats
        inv = (await client.get(f"{LB_URL}/inventory/A/W1")).json()
        assert inv["available"] == 3 and inv["reserved"] == 0 and inv["sold"] == 0, inv
    await _assert_invariants("Test 6", zero_res=True)
    print("  PASS Test 6")


async def test_7_sigkill_payment_pending_after_gateway_and_unreachable() -> None:
    print("Test 7a: SIGKILL during PAYMENT_PENDING after gateway charge -> CONFIRMED without double charge...")
    await seed_via_api(
        LB_URL,
        {
            "reset": True,
            "nodes": [{"node_id": "W1", "node_type": "WAREHOUSE", "lat": 0.0, "lon": 0.0}],
            "inventory": [{"sku_id": "A", "node_id": "W1", "on_hand": 3, "safety_stock": 0, "shard_count": 2}],
        },
        DEFAULT_PAYMENT_URL,
    )
    api1_cid = _run(["docker", "compose", "ps", "-q", "api-1"])

    async def shoot_slow() -> None:
        try:
            async with httpx.AsyncClient(timeout=15.0) as client:
                await client.post(
                    f"{R1_URL}/checkout",
                    headers={"Idempotency-Key": f"t7a-{uuid4()}"},
                    json={"items": [{"sku_id": "A", "qty": 1}], "card_token": "slow_succeed_800ms"},
                )
        except Exception:
            pass

    t = asyncio.create_task(shoot_slow())
    conn = await asyncpg.connect(DEFAULT_DB_URL)
    try:
        order_id = None
        for _ in range(80):
            row = await conn.fetchrow("SELECT id, status FROM orders ORDER BY created_at DESC LIMIT 1")
            if row and row["status"] == "PAYMENT_PENDING":
                order_id = row["id"]
                break
            await asyncio.sleep(0.05)
        assert order_id is not None
        await asyncio.sleep(0.25)  # Gateway already received & recorded CHARGED, api-1 still sleeping 800ms
        _run(["docker", "kill", "--signal=SIGKILL", api1_cid])
        await t

        for _ in range(30):
            cur = await conn.fetchrow("SELECT status FROM orders WHERE id = $1", order_id)
            if cur["status"] == "CONFIRMED":
                break
            await asyncio.sleep(0.5)
        assert cur["status"] == "CONFIRMED", cur
    finally:
        await conn.close()
        _run(["docker", "compose", "start", "api-1"])
        await _wait_healthy(R1_URL)

    async with httpx.AsyncClient(timeout=10.0) as client:
        pstats = (await client.get(f"{DEFAULT_PAYMENT_URL}/stats")).json()
        assert pstats["total_attempts"] == 1 and pstats["counts"]["CHARGED"] == 1, pstats
    await _assert_invariants("Test 7a", zero_res=True)
    print("  PASS Test 7a")

    print("Test 7b: SIGKILL during PAYMENT_PENDING with unreachable gateway (503) -> stays PAYMENT_UNKNOWN, then recovers...")
    await seed_via_api(
        LB_URL,
        {
            "reset": True,
            "nodes": [{"node_id": "W1", "node_type": "WAREHOUSE", "lat": 0.0, "lon": 0.0}],
            "inventory": [{"sku_id": "A", "node_id": "W1", "on_hand": 3, "safety_stock": 0, "shard_count": 2}],
        },
        DEFAULT_PAYMENT_URL,
    )
    async with httpx.AsyncClient(timeout=10.0) as client:
        # Inject 503 on GET /charges/{key} BEFORE recovery polls!
        await client.post(f"{DEFAULT_PAYMENT_URL}/faults", json={"force_query_status": 503})

    t = asyncio.create_task(shoot_slow())
    conn = await asyncpg.connect(DEFAULT_DB_URL)
    try:
        order_id = None
        for _ in range(80):
            row = await conn.fetchrow("SELECT id, status FROM orders ORDER BY created_at DESC LIMIT 1")
            if row and row["status"] == "PAYMENT_PENDING":
                order_id = row["id"]
                break
            await asyncio.sleep(0.05)
        assert order_id is not None
        await asyncio.sleep(0.25)
        _run(["docker", "kill", "--signal=SIGKILL", api1_cid])
        await t

        # Wait past 5s lease so api-2 attempts recovery against 503 gateway
        for _ in range(25):
            cur = await conn.fetchrow("SELECT status FROM orders WHERE id = $1", order_id)
            if cur["status"] == "PAYMENT_UNKNOWN":
                break
            await asyncio.sleep(0.5)
        assert cur["status"] == "PAYMENT_UNKNOWN", f"Expected PAYMENT_UNKNOWN under 503, got {cur}"

        # Stock MUST still be reserved (NOT released / declined)!
        async with httpx.AsyncClient(timeout=10.0) as client:
            inv_mid = (await client.get(f"{LB_URL}/inventory/A/W1")).json()
            assert inv_mid["reserved"] == 1 and inv_mid["available"] == 2, inv_mid
            # Clear 503 fault -> reconciler completes CONFIRMED!
            await client.post(f"{DEFAULT_PAYMENT_URL}/faults", json={"force_query_status": None})

        for _ in range(25):
            cur = await conn.fetchrow("SELECT status FROM orders WHERE id = $1", order_id)
            if cur["status"] == "CONFIRMED":
                break
            await asyncio.sleep(0.5)
        assert cur["status"] == "CONFIRMED", cur
    finally:
        await conn.close()
        async with httpx.AsyncClient(timeout=5.0) as client:
            await client.post(f"{DEFAULT_PAYMENT_URL}/faults", json={"force_query_status": None})
        _run(["docker", "compose", "start", "api-1"])
        await _wait_healthy(R1_URL)

    await _assert_invariants("Test 7b", zero_res=True)
    print("  PASS Test 7b")


async def test_8_9_10_idempotency_edge_cases_and_restart() -> None:
    print("Test 8, 9, 10: Payload mismatch (422), missing key (400), and persistence after restart...")
    await seed_via_api(
        LB_URL,
        {
            "reset": True,
            "nodes": [{"node_id": "W1", "node_type": "WAREHOUSE", "lat": 0.0, "lon": 0.0}],
            "inventory": [{"sku_id": "A", "node_id": "W1", "on_hand": 10, "safety_stock": 0, "shard_count": 2}],
        },
        DEFAULT_PAYMENT_URL,
    )
    async with httpx.AsyncClient(timeout=10.0) as client:
        # Test 9: Missing Idempotency-Key across all write endpoints
        r_no_res = await client.post(f"{LB_URL}/reservations", json={"items": [{"sku_id": "A", "qty": 1}]})
        assert r_no_res.status_code == 400
        r_no_del = await client.delete(f"{LB_URL}/reservations/{uuid4()}")
        assert r_no_del.status_code == 400
        r_no_chk = await client.post(f"{LB_URL}/checkout", json={"items": [{"sku_id": "A", "qty": 1}]})
        assert r_no_chk.status_code == 400

        # Ambiguous both reservation_id and items -> 422 validation error
        r_both = await client.post(
            f"{LB_URL}/checkout",
            headers={"Idempotency-Key": f"t-both-{uuid4()}"},
            json={"reservation_id": str(uuid4()), "items": [{"sku_id": "A", "qty": 1}]},
        )
        assert r_both.status_code == 422, r_both.text

        # Test 8: Same Idempotency-Key with different payload across replicas -> 422
        k_res = f"t8-res-{uuid4()}"
        ok_res = await client.post(
            f"{R1_URL}/reservations",
            headers={"Idempotency-Key": k_res},
            json={"items": [{"sku_id": "A", "qty": 1}]},
        )
        assert ok_res.status_code == 201
        bad_res = await client.post(
            f"{R2_URL}/reservations",
            headers={"Idempotency-Key": k_res},
            json={"items": [{"sku_id": "A", "qty": 2}]},
        )
        assert bad_res.status_code == 422, bad_res.text

        k_chk = f"t8-chk-{uuid4()}"
        ok_chk = await client.post(
            f"{R1_URL}/checkout",
            headers={"Idempotency-Key": k_chk},
            json={"items": [{"sku_id": "A", "qty": 1}], "card_token": "always_succeed"},
        )
        assert ok_chk.status_code == 201
        orig_order_id = ok_chk.json()["order_id"]
        bad_chk = await client.post(
            f"{R2_URL}/checkout",
            headers={"Idempotency-Key": k_chk},
            json={"items": [{"sku_id": "A", "qty": 3}], "card_token": "always_succeed"},
        )
        assert bad_chk.status_code == 422, bad_chk.text

        # Delete the reservation created above so zero reserved remains after restart
        await client.delete(
            f"{LB_URL}/reservations/{ok_res.json()['reservation_id']}",
            headers={"Idempotency-Key": f"t8-del-{uuid4()}"},
        )

    # Test 10: Idempotency survives replica container restart
    _run(["docker", "compose", "restart", "api-1", "api-2"])
    await _wait_healthy(R1_URL)
    await _wait_healthy(R2_URL)

    async with httpx.AsyncClient(timeout=10.0) as client:
        replay = await client.post(
            f"{R2_URL}/checkout",
            headers={"Idempotency-Key": k_chk},
            json={"items": [{"sku_id": "A", "qty": 1}], "card_token": "always_succeed"},
        )
        assert replay.status_code == 201 and replay.json()["order_id"] == orig_order_id, replay.text

    await _assert_invariants("Test 8, 9, 10", zero_res=True)
    print("  PASS Test 8, 9, 10")


async def main() -> None:
    t0 = time.perf_counter()
    await test_1_expired_reservation_checkout()
    await test_2_expiry_vs_checkout_delete_race()
    await test_3_expiry_after_container_restart()
    await test_4_and_5_repeated_reconciliation_and_compensation()
    await test_6_sigkill_payment_pending_before_gateway()
    await test_7_sigkill_payment_pending_after_gateway_and_unreachable()
    await test_8_9_10_idempotency_edge_cases_and_restart()
    print(f"\nALL ADVERSARIAL TESTS (Tests 1-10) PASSED in {time.perf_counter() - t0:.2f}s")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as exc:
        print(f"FAILED: {exc}", file=sys.stderr)
        raise
