"""Checkout saga orchestration, compensation, and crash recovery."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import json
import os
import random
import time
from typing import Any, Optional
from uuid import UUID, uuid4

import asyncpg

from app.config import settings
from app.db import run_tx_with_deadlock_retry
from app.idempotency import complete_idempotency
from app.inventory import (
    InsufficientNodeStockError,
    InsufficientStockError,
    fetch_candidate_nodes,
    finalize_allocation_and_confirm,
    release_reservation_shards,
    reserve_sharded_plan,
)
from app.models import CheckoutRequest, ReserveRequest
from app.optimizer import (
    normalize_demand,
    solve_optimal_allocation,
)
from app.payment_client import charge_payment, query_payment_status


def _format_dt(dt: Optional[datetime]) -> Optional[str]:
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.isoformat()


async def build_order_payload(conn: asyncpg.Connection, order_id: UUID) -> dict[str, Any]:
    """Serialize canonical order response from DB state."""
    order = await conn.fetchrow("SELECT * FROM orders WHERE id = $1", order_id)
    if order is None:
        raise RuntimeError(f"Order {order_id} not found")

    allocs = await conn.fetch(
        """
        SELECT sku_id, node_id, SUM(qty)::INT AS qty, MAX(distance_km) AS distance_km
        FROM allocations
        WHERE order_id = $1
        GROUP BY sku_id, node_id
        ORDER BY node_id ASC, sku_id ASC
        """,
        order_id,
    )
    distinct_nodes = {a["node_id"]: float(a["distance_km"]) for a in allocs}

    return {
        "order_id": str(order["id"]),
        "reservation_id": str(order["reservation_id"]),
        "status": order["status"],
        "amount_cents": int(order["amount_cents"]),
        "payment_tx_id": order["payment_tx_id"],
        "payment_error": order["payment_error"],
        "shipments_count": len(distinct_nodes),
        "total_distance_km": round(sum(distinct_nodes.values()), 4),
        "allocations": [
            {
                "sku_id": a["sku_id"],
                "node_id": a["node_id"],
                "qty": int(a["qty"]),
                "distance_km": round(float(a["distance_km"]), 4),
            }
            for a in allocs
        ],
        "created_at": _format_dt(order["created_at"]),
        "updated_at": _format_dt(order["updated_at"]),
    }


async def _check_or_finalize_oos_on_contention(
    pool: asyncpg.Pool,
    demand: dict[str, int],
    customer_lat: float,
    customer_lon: float,
    attempt: int,
    idem_key: str,
    method: str,
    path: str,
    exhausted_msg: str,
) -> Optional[tuple[int, dict[str, Any]]]:
    """
    On late contention/deadlock retries, re-check committed stock feasibility across all nodes:
    allow bounded extra re-plan retries while committed stock can still cover the cart; only
    emit 409 once globally infeasible or retry budget is strictly exhausted.
    """
    if attempt < settings.max_reserve_retries - 1:
        return None
    hard_cap = settings.max_reserve_retries + 2
    async with pool.acquire() as conn:
        async with conn.transaction():
            candidates = await fetch_candidate_nodes(
                conn, list(demand.keys()), customer_lat, customer_lon
            )
            feasible = solve_optimal_allocation(
                demand,
                candidates,
                max_nodes_visited=settings.optimizer_max_nodes_visited,
                time_budget_ms=settings.optimizer_time_budget_ms,
            ).feasible
            if not feasible or attempt >= hard_cap:
                msg = (
                    "Insufficient online-sellable stock across all nodes"
                    if not feasible
                    else exhausted_msg
                )
                err_body = {"error": "OUT_OF_STOCK", "message": msg}
                await complete_idempotency(conn, idem_key, method, path, 409, err_body)
                return 409, err_body
    return None


async def create_reservation(
    pool: asyncpg.Pool,
    req: ReserveRequest,
    idem_key: str,
    method: str,
    path: str,
) -> tuple[int, dict[str, Any]]:
    """Reserve cart lines with TTL and store idempotency response."""
    demand = normalize_demand([(item.sku_id, item.qty) for item in req.items])
    ttl = req.ttl_seconds if req.ttl_seconds is not None else settings.reservation_ttl_seconds

    for attempt in range(settings.max_reserve_retries + 3):
        reservation_id = uuid4()
        try:
            async with pool.acquire() as conn:
                async with conn.transaction():
                    candidates = await fetch_candidate_nodes(
                        conn, list(demand.keys()), req.customer_lat, req.customer_lon
                    )
                    plan = solve_optimal_allocation(
                        demand,
                        candidates,
                        max_nodes_visited=settings.optimizer_max_nodes_visited,
                        time_budget_ms=settings.optimizer_time_budget_ms,
                    )
                    if not plan.feasible:
                        err_body = {
                            "error": "OUT_OF_STOCK",
                            "message": "Insufficient online-sellable inventory across all fulfilment nodes",
                        }
                        await complete_idempotency(conn, idem_key, method, path, 409, err_body)
                        return 409, err_body

                    expires_at = datetime.now(timezone.utc) + timedelta(seconds=ttl)
                    shard_counts = {
                        (sku, c.node_id): sc
                        for c in candidates
                        for sku, sc in c.shard_count_by_sku.items()
                    }
                    await conn.execute(
                        """
                        INSERT INTO reservations (id, status, customer_lat, customer_lon, expires_at)
                        VALUES ($1, 'ACTIVE', $2, $3, $4)
                        """,
                        reservation_id,
                        req.customer_lat,
                        req.customer_lon,
                        expires_at,
                    )
                    await reserve_sharded_plan(
                        conn,
                        reservation_id,
                        plan,
                        shard_counts=shard_counts,
                        allow_blocking_fallback=(
                            attempt >= max(1, settings.max_reserve_retries - 2)
                        ),
                    )

                    # Aggregate lines by (sku_id, node_id) for clean response
                    grouped: dict[tuple[str, str], dict[str, Any]] = {}
                    for a in plan.assignments:
                        k = (a.sku_id, a.node_id)
                        if k not in grouped:
                            grouped[k] = {
                                "sku_id": a.sku_id,
                                "node_id": a.node_id,
                                "qty": 0,
                                "distance_km": a.distance_km,
                            }
                        grouped[k]["qty"] += a.qty

                    body = {
                        "reservation_id": str(reservation_id),
                        "status": "ACTIVE",
                        "expires_at": _format_dt(expires_at),
                        "lines": list(grouped.values()),
                        "allocation_explanation": plan.explanation,
                    }
                    await complete_idempotency(conn, idem_key, method, path, 201, body)
                    return 201, body
        except (InsufficientNodeStockError, asyncpg.exceptions.DeadlockDetectedError):
            oos = await _check_or_finalize_oos_on_contention(
                pool,
                demand,
                req.customer_lat,
                req.customer_lon,
                attempt,
                idem_key,
                method,
                path,
                "Contended stock exhausted during reservation",
            )
            if oos is not None:
                return oos
            await asyncio.sleep(random.uniform(0.005, 0.02) * min(attempt + 1, settings.max_reserve_retries))

    return 409, {"error": "OUT_OF_STOCK", "message": "Unable to reserve stock"}


async def release_reservation(
    pool: asyncpg.Pool,
    reservation_id: UUID,
    idem_key: str,
    method: str,
    path: str,
) -> tuple[int, dict[str, Any]]:
    """Explicitly release an ACTIVE reservation back to available stock."""
    async def _do_release(conn: asyncpg.Connection) -> tuple[int, dict[str, Any]]:
        res = await conn.fetchrow(
            "SELECT id, status FROM reservations WHERE id = $1 FOR UPDATE",
            reservation_id,
        )
        if res is None:
            body = {"error": "RESERVATION_NOT_FOUND"}
            await complete_idempotency(conn, idem_key, method, path, 404, body)
            return 404, body

        if res["status"] != "ACTIVE":
            body = {
                "error": "RESERVATION_NOT_ACTIVE",
                "status": res["status"],
            }
            await complete_idempotency(conn, idem_key, method, path, 409, body)
            return 409, body

        released = await release_reservation_shards(conn, reservation_id)
        await conn.execute(
            """
            UPDATE reservations
            SET status = 'RELEASED', updated_at = NOW()
            WHERE id = $1
            """,
            reservation_id,
        )
        body = {
            "reservation_id": str(reservation_id),
            "status": "RELEASED",
            "released_units": released,
        }
        await complete_idempotency(conn, idem_key, method, path, 200, body)
        return 200, body

    return await run_tx_with_deadlock_retry(
        pool, _do_release, max_retries=settings.max_reserve_retries
    )


async def _compensate_order(
    conn: asyncpg.Connection,
    order_id: UUID,
    reservation_id: UUID,
    new_status: str,
    error_reason: Optional[str],
) -> None:
    """Release reserved stock back to available shards and finalize declined/failed order."""
    res = await conn.fetchrow(
        "SELECT id, status FROM reservations WHERE id = $1 FOR UPDATE",
        reservation_id,
    )
    if res is not None and res["status"] in ("ACTIVE", "CHECKOUT_IN_PROGRESS"):
        await release_reservation_shards(conn, reservation_id)
        await conn.execute(
            "UPDATE reservations SET status = 'RELEASED', updated_at = NOW() WHERE id = $1",
            reservation_id,
        )

    await conn.execute(
        """
        UPDATE orders
        SET status = $2,
            payment_error = COALESCE($3, payment_error),
            lease_owner = NULL,
            lease_expires_at = NULL,
            next_reconcile_at = NULL,
            updated_at = NOW()
        WHERE id = $1
        """,
        order_id,
        new_status,
        error_reason,
    )


async def execute_checkout(
    pool: asyncpg.Pool,
    req: CheckoutRequest,
    idem_key: str,
    method: str,
    path: str,
    chaos_pause_before_payment_ms: int = 0,
    chaos_pause_after_payment_ms: int = 0,
    chaos_pause_during_confirm_ms: int = 0,
    chaos_pause_before_idem_ms: int = 0,
) -> tuple[int, dict[str, Any]]:
    """
    Execute the 3-step checkout saga:
      1. Reserve / confirm reservation -> persist PAYMENT_PENDING order
      2. Charge external payment provider (outside DB transaction!)
      3. Allocate & confirm OR handle DECLINED/UNKNOWN
    """
    order_id = uuid4()
    payment_key = f"pay-{order_id}"
    ttl = req.ttl_seconds if req.ttl_seconds is not None else settings.reservation_ttl_seconds

    # --- STEP 1: Confirm existing reservation OR reserve inline items ---
    demand: dict[str, int] = {}
    reservation_id: Optional[UUID] = req.reservation_id
    customer_lat = req.customer_lat
    customer_lon = req.customer_lon

    if reservation_id is not None:
        async with pool.acquire() as conn:
            async with conn.transaction():
                res = await conn.fetchrow(
                    "SELECT * FROM reservations WHERE id = $1 FOR UPDATE",
                    reservation_id,
                )
                if res is None:
                    body = {"error": "RESERVATION_NOT_FOUND"}
                    await complete_idempotency(conn, idem_key, method, path, 404, body)
                    return 404, body

                now_utc = datetime.now(timezone.utc)
                if res["status"] == "ACTIVE" and res["expires_at"] <= now_utc:
                    await release_reservation_shards(conn, reservation_id)
                    await conn.execute(
                        "UPDATE reservations SET status = 'EXPIRED', updated_at = NOW() WHERE id = $1",
                        reservation_id,
                    )
                    body = {"error": "RESERVATION_EXPIRED", "reservation_id": str(reservation_id)}
                    await complete_idempotency(conn, idem_key, method, path, 409, body)
                    return 409, body

                if res["status"] != "ACTIVE":
                    body = {
                        "error": "RESERVATION_NOT_ACTIVE",
                        "status": res["status"],
                        "reservation_id": str(reservation_id),
                    }
                    await complete_idempotency(conn, idem_key, method, path, 409, body)
                    return 409, body

                rlines = await conn.fetch(
                    "SELECT sku_id, qty FROM reservation_lines WHERE reservation_id = $1",
                    reservation_id,
                )
                demand = normalize_demand([(r["sku_id"], int(r["qty"])) for r in rlines])
                customer_lat = float(res["customer_lat"])
                customer_lon = float(res["customer_lon"])

                await conn.execute(
                    "UPDATE reservations SET status = 'CHECKOUT_IN_PROGRESS', updated_at = NOW() WHERE id = $1",
                    reservation_id,
                )
                await conn.execute(
                    """
                    INSERT INTO orders (
                        id, reservation_id, status, amount_cents, card_token,
                        customer_lat, customer_lon, requested_items,
                        payment_idempotency_key, lease_owner, lease_expires_at,
                        idempotency_key, idempotency_method, idempotency_path
                    )
                    VALUES (
                        $1, $2, 'PAYMENT_PENDING', $3, $4,
                        $5, $6, $7::JSONB,
                        $8, $9, NOW() + make_interval(secs => $10),
                        $11, $12, $13
                    )
                    """,
                    order_id,
                    reservation_id,
                    req.amount_cents,
                    req.card_token,
                    customer_lat,
                    customer_lon,
                    json.dumps(demand),
                    payment_key,
                    settings.replica_id,
                    float(settings.saga_lease_seconds),
                    idem_key,
                    method,
                    path,
                )
                await conn.execute(
                    """
                    UPDATE idempotency_keys
                    SET order_id = $4, updated_at = NOW()
                    WHERE idempotency_key = $1 AND method = $2 AND path = $3
                    """,
                    idem_key,
                    method,
                    path,
                    order_id,
                )
    else:
        assert req.items is not None
        demand = normalize_demand([(i.sku_id, i.qty) for i in req.items])
        reserved_ok = False
        for attempt in range(settings.max_reserve_retries + 3):
            reservation_id = uuid4()
            try:
                async with pool.acquire() as conn:
                    async with conn.transaction():
                        candidates = await fetch_candidate_nodes(
                            conn, list(demand.keys()), customer_lat, customer_lon
                        )
                        plan = solve_optimal_allocation(
                            demand,
                            candidates,
                            max_nodes_visited=settings.optimizer_max_nodes_visited,
                            time_budget_ms=settings.optimizer_time_budget_ms,
                        )
                        if not plan.feasible:
                            body = {
                                "error": "OUT_OF_STOCK",
                                "message": "Insufficient online-sellable stock across all nodes",
                            }
                            await complete_idempotency(conn, idem_key, method, path, 409, body)
                            return 409, body

                        expires_at = datetime.now(timezone.utc) + timedelta(seconds=ttl)
                        shard_counts = {
                            (sku, c.node_id): sc
                            for c in candidates
                            for sku, sc in c.shard_count_by_sku.items()
                        }
                        await conn.execute(
                            """
                            INSERT INTO reservations (id, status, customer_lat, customer_lon, expires_at)
                            VALUES ($1, 'CHECKOUT_IN_PROGRESS', $2, $3, $4)
                            """,
                            reservation_id,
                            customer_lat,
                            customer_lon,
                            expires_at,
                        )
                        await conn.execute(
                            """
                            INSERT INTO orders (
                                id, reservation_id, status, amount_cents, card_token,
                                customer_lat, customer_lon, requested_items,
                                payment_idempotency_key, lease_owner, lease_expires_at,
                                idempotency_key, idempotency_method, idempotency_path
                            )
                            VALUES (
                                $1, $2, 'PAYMENT_PENDING', $3, $4,
                                $5, $6, $7::JSONB,
                                $8, $9, NOW() + make_interval(secs => $10),
                                $11, $12, $13
                            )
                            """,
                            order_id,
                            reservation_id,
                            req.amount_cents,
                            req.card_token,
                            customer_lat,
                            customer_lon,
                            json.dumps(demand),
                            payment_key,
                            settings.replica_id,
                            float(settings.saga_lease_seconds),
                            idem_key,
                            method,
                            path,
                        )
                        await conn.execute(
                            """
                            UPDATE idempotency_keys
                            SET order_id = $4, updated_at = NOW()
                            WHERE idempotency_key = $1 AND method = $2 AND path = $3
                            """,
                            idem_key,
                            method,
                            path,
                            order_id,
                        )
                        await reserve_sharded_plan(
                            conn,
                            reservation_id,
                            plan,
                            shard_counts=shard_counts,
                            allow_blocking_fallback=(
                                attempt >= max(1, settings.max_reserve_retries - 2)
                            ),
                        )
                        reserved_ok = True
                        break
            except (InsufficientNodeStockError, asyncpg.exceptions.DeadlockDetectedError):
                oos = await _check_or_finalize_oos_on_contention(
                    pool,
                    demand,
                    customer_lat,
                    customer_lon,
                    attempt,
                    idem_key,
                    method,
                    path,
                    "Contended stock exhausted during checkout",
                )
                if oos is not None:
                    return oos
                await asyncio.sleep(random.uniform(0.005, 0.02) * min(attempt + 1, settings.max_reserve_retries))
        if not reserved_ok:
            return 409, {"error": "OUT_OF_STOCK"}

    assert reservation_id is not None
    tx1_done = time.monotonic()

    if chaos_pause_before_payment_ms > 0 and os.getenv("CHAOS_HOOKS_ENABLED", "false").lower() == "true":
        await asyncio.sleep(min(chaos_pause_before_payment_ms, 10000) / 1000.0)

    # Fence against stale lease if this worker stalled near/past saga_lease_seconds before payment.
    if (chaos_pause_before_payment_ms > 0) or (
        (time.monotonic() - tx1_done) >= settings.saga_lease_seconds * 0.8
    ):
        lease_wait_deadline = time.monotonic() + float(settings.saga_lease_seconds) + 2.0
        while True:
            async with pool.acquire() as conn:
                async with conn.transaction():
                    order_row = await conn.fetchrow(
                        "SELECT id, status, lease_owner FROM orders WHERE id = $1 FOR UPDATE",
                        order_id,
                    )
                    if order_row is None:
                        raise RuntimeError(f"Order {order_id} missing before payment")
                    if order_row["status"] != "PAYMENT_PENDING":
                        return await _return_existing_order_outcome(conn, order_id, idem_key, method, path)
                    if order_row["lease_owner"] == settings.replica_id:
                        await conn.execute(
                            """
                            UPDATE orders
                            SET lease_owner = $2,
                                lease_expires_at = NOW() + make_interval(secs => $3),
                                updated_at = NOW()
                            WHERE id = $1
                            """,
                            order_id,
                            settings.replica_id,
                            float(settings.saga_lease_seconds),
                        )
                        break
            if time.monotonic() >= lease_wait_deadline:
                async with pool.acquire() as conn:
                    async with conn.transaction():
                        return await _return_existing_order_outcome(conn, order_id, idem_key, method, path)
            await asyncio.sleep(0.1)

    # --- STEP 2: Charge External Payment Service (NO DB locks held!) ---
    pay_res = await charge_payment(payment_key, str(order_id), req.amount_cents, req.card_token)

    if pay_res.state == "DECLINED":
        async def _do_decline(conn: asyncpg.Connection) -> Optional[tuple[int, dict[str, Any]]]:
            order_row = await conn.fetchrow(
                "SELECT id, status FROM orders WHERE id = $1 FOR UPDATE",
                order_id,
            )
            if order_row["status"] in ("PAYMENT_PENDING", "PAYMENT_UNKNOWN"):
                await _compensate_order(
                    conn, order_id, reservation_id, "PAYMENT_DECLINED", pay_res.error
                )
                return await _return_existing_order_outcome(conn, order_id, idem_key, method, path)
            if order_row["status"] != "PAYMENT_SUCCEEDED":
                return await _return_existing_order_outcome(conn, order_id, idem_key, method, path)
            return None

        decline_outcome = await run_tx_with_deadlock_retry(
            pool, _do_decline, max_retries=settings.max_reserve_retries
        )
        if decline_outcome is not None:
            return decline_outcome

    elif pay_res.state == "UNKNOWN":
        async with pool.acquire() as conn:
            async with conn.transaction():
                order_row = await conn.fetchrow(
                    "SELECT id, status FROM orders WHERE id = $1 FOR UPDATE",
                    order_id,
                )
                if order_row["status"] == "PAYMENT_PENDING":
                    await conn.execute(
                        """
                        UPDATE orders
                        SET status = 'PAYMENT_UNKNOWN',
                            payment_error = $2,
                            lease_owner = NULL,
                            lease_expires_at = NULL,
                            next_reconcile_at = NOW() + INTERVAL '1 second',
                            updated_at = NOW()
                        WHERE id = $1
                        """,
                        order_id,
                        pay_res.error,
                    )
                    return await _return_existing_order_outcome(conn, order_id, idem_key, method, path)
                if order_row["status"] != "PAYMENT_SUCCEEDED":
                    return await _return_existing_order_outcome(conn, order_id, idem_key, method, path)

    else:
        # --- STEP 2.5: Persist PAYMENT_SUCCEEDED before Step 3 Allocation ---
        async with pool.acquire() as conn:
            async with conn.transaction():
                order_row = await conn.fetchrow(
                    "SELECT id, status FROM orders WHERE id = $1 FOR UPDATE",
                    order_id,
                )
                if order_row["status"] in ("PAYMENT_PENDING", "PAYMENT_UNKNOWN"):
                    await conn.execute(
                        """
                        UPDATE orders
                        SET status = 'PAYMENT_SUCCEEDED',
                            payment_tx_id = $2,
                            lease_owner = $3,
                            lease_expires_at = NOW() + make_interval(secs => $4),
                            updated_at = NOW()
                        WHERE id = $1
                        """,
                        order_id,
                        pay_res.tx_id,
                        settings.replica_id,
                        float(settings.saga_lease_seconds),
                    )
                elif order_row["status"] != "PAYMENT_SUCCEEDED":
                    return await _return_existing_order_outcome(conn, order_id, idem_key, method, path)

    # Optional chaos test pause (only active when CHAOS_HOOKS_ENABLED=true) to allow
    # deterministic SIGKILL right between PAYMENT_SUCCEEDED and Step 3 Allocation.
    if chaos_pause_after_payment_ms > 0 and os.getenv("CHAOS_HOOKS_ENABLED", "false").lower() == "true":
        await asyncio.sleep(min(chaos_pause_after_payment_ms, 10000) / 1000.0)

    # --- STEP 3: Allocate Fulfilment Nodes & Confirm Order ---
    split_idem_chaos = (
        chaos_pause_before_idem_ms > 0
        and os.getenv("CHAOS_HOOKS_ENABLED", "false").lower() == "true"
    )

    async def _do_step3(conn: asyncpg.Connection) -> Optional[tuple[int, dict[str, Any]]]:
        order_row = await conn.fetchrow(
            "SELECT id, status FROM orders WHERE id = $1 FOR UPDATE",
            order_id,
        )
        if order_row["status"] == "PAYMENT_SUCCEEDED":
            await finalize_allocation_and_confirm(
                conn,
                order_id,
                reservation_id,
                demand,
                customer_lat,
                customer_lon,
                chaos_pause_during_confirm_ms=chaos_pause_during_confirm_ms,
            )
        if split_idem_chaos:
            return None
        return await _return_existing_order_outcome(conn, order_id, idem_key, method, path)

    step3_res = await run_tx_with_deadlock_retry(
        pool, _do_step3, max_retries=settings.max_reserve_retries
    )
    if step3_res is not None:
        return step3_res

    await asyncio.sleep(min(chaos_pause_before_idem_ms, 10000) / 1000.0)

    async def _do_persist_idem(conn: asyncpg.Connection) -> tuple[int, dict[str, Any]]:
        return await _return_existing_order_outcome(conn, order_id, idem_key, method, path)

    return await run_tx_with_deadlock_retry(
        pool, _do_persist_idem, max_retries=settings.max_reserve_retries
    )


def _http_status_for_order(body: dict[str, Any]) -> int:
    """Map canonical order status to terminal HTTP status code."""
    st = body["status"]
    if st == "CONFIRMED":
        return 201
    if st == "PAYMENT_DECLINED":
        body.setdefault("error", st)
        return 402
    if st == "FAILED":
        body.setdefault("error", st)
        return 503
    return 202


async def _return_existing_order_outcome(
    conn: asyncpg.Connection,
    order_id: UUID,
    idem_key: str,
    method: str,
    path: str,
) -> tuple[int, dict[str, Any]]:
    """Build current order payload, finalize idempotency if pending, and return status + body."""
    body = await build_order_payload(conn, order_id)
    code = _http_status_for_order(body)
    await complete_idempotency(conn, idem_key, method, path, code, body, order_id)
    return code, body


async def finish_idempotency_if_pending(conn: asyncpg.Connection, order: asyncpg.Record) -> None:
    """When background recovery/reconciliation completes an interrupted saga, resolve idempotency key."""
    if not order["idempotency_key"] or not order["idempotency_method"] or not order["idempotency_path"]:
        return
    body = await build_order_payload(conn, order["id"])
    code = _http_status_for_order(body)
    await complete_idempotency(
        conn,
        order["idempotency_key"],
        order["idempotency_method"],
        order["idempotency_path"],
        code,
        body,
        order["id"],
    )
