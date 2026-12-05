"""Background workers for reservation expiry, payment reconciliation, and saga crash recovery."""

from __future__ import annotations

import asyncio
import json
import logging

import asyncpg

from app.config import settings
from app.db import run_tx_with_deadlock_retry
from app.inventory import finalize_allocation_and_confirm, release_reservation_shards
from app.payment_client import query_payment_status
from app.saga import _compensate_order, finish_idempotency_if_pending

logger = logging.getLogger("inventory.workers")


async def sweep_expired_reservations_once(pool: asyncpg.Pool) -> int:
    """Release one batch (looped while full) of expired ACTIVE reservations."""
    total = 0

    async def _sweep_batch(conn: asyncpg.Connection) -> int:
        rows = await conn.fetch(
            """
            SELECT id
            FROM reservations
            WHERE status = 'ACTIVE' AND expires_at <= NOW()
            ORDER BY expires_at ASC
            LIMIT 100
            FOR UPDATE SKIP LOCKED
            """
        )
        if not rows:
            return 0
        for r in rows:
            res_id = r["id"]
            await release_reservation_shards(conn, res_id)
            await conn.execute(
                """
                UPDATE reservations
                SET status = 'EXPIRED', updated_at = NOW()
                WHERE id = $1
                """,
                res_id,
            )
        return len(rows)

    while True:
        batch_count = await run_tx_with_deadlock_retry(
            pool, _sweep_batch, max_retries=settings.max_reserve_retries
        )
        if batch_count == 0:
            break
        total += batch_count
        if batch_count < 100:
            break
    return total


async def reconcile_unknown_payments_once(pool: asyncpg.Pool) -> int:
    """Poll payment provider for PAYMENT_UNKNOWN orders and drive saga to completion."""
    claimed = []
    async with pool.acquire() as conn:
        async with conn.transaction():
            claimed = await conn.fetch(
                """
                SELECT id, reservation_id, payment_idempotency_key,
                       customer_lat, customer_lon, requested_items, reconcile_attempts
                FROM orders
                WHERE status = 'PAYMENT_UNKNOWN'
                  AND (next_reconcile_at IS NULL OR next_reconcile_at <= NOW())
                ORDER BY next_reconcile_at ASC NULLS FIRST
                LIMIT 25
                FOR UPDATE SKIP LOCKED
                """
            )
            if claimed:
                ids = [r["id"] for r in claimed]
                await conn.execute(
                    """
                    UPDATE orders
                    SET next_reconcile_at = NOW() + INTERVAL '15 seconds',
                        updated_at = NOW()
                    WHERE id = ANY($1::UUID[])
                    """,
                    ids,
                )

    processed = 0
    for row in claimed:
        order_id = row["id"]
        res = await query_payment_status(row["payment_idempotency_key"])
        demand = (
            json.loads(row["requested_items"])
            if isinstance(row["requested_items"], str)
            else dict(row["requested_items"])
        )

        async def _apply_reconcile(conn: asyncpg.Connection) -> int:
            order = await conn.fetchrow("SELECT * FROM orders WHERE id = $1 FOR UPDATE", order_id)
            if order is None or order["status"] != "PAYMENT_UNKNOWN":
                return 0

            if res.state == "CHARGED":
                await conn.execute(
                    """
                    UPDATE orders
                    SET status = 'PAYMENT_SUCCEEDED',
                        payment_tx_id = COALESCE($2, payment_tx_id),
                        updated_at = NOW()
                    WHERE id = $1
                    """,
                    order_id,
                    res.tx_id,
                )
                await finalize_allocation_and_confirm(
                    conn,
                    order_id,
                    order["reservation_id"],
                    demand,
                    float(order["customer_lat"]),
                    float(order["customer_lon"]),
                )
                order = await conn.fetchrow("SELECT * FROM orders WHERE id = $1", order_id)
                await finish_idempotency_if_pending(conn, order)
                return 1

            if res.state in ("DECLINED", "NOT_CHARGED"):
                await _compensate_order(
                    conn,
                    order_id,
                    order["reservation_id"],
                    "PAYMENT_DECLINED",
                    res.error or res.state,
                )
                order = await conn.fetchrow("SELECT * FROM orders WHERE id = $1", order_id)
                await finish_idempotency_if_pending(conn, order)
                return 1

            if res.state == "NOT_FOUND":
                # Gateway confirmed no charge record exists; compensate as FAILED (not card decline).
                await _compensate_order(
                    conn,
                    order_id,
                    order["reservation_id"],
                    "FAILED",
                    res.error or "charge_not_found_at_provider",
                )
                order = await conn.fetchrow("SELECT * FROM orders WHERE id = $1", order_id)
                await finish_idempotency_if_pending(conn, order)
                return 1

            attempts = int(order["reconcile_attempts"]) + 1
            if attempts >= settings.max_reconcile_attempts:
                # External payment status remains unverified (PENDING/UNREACHABLE):
                # NEVER declare the payment failed or release stock without proof.
                # Keep PAYMENT_UNKNOWN with reserved hold and slow-poll every 60s.
                await conn.execute(
                    """
                    UPDATE orders
                    SET reconcile_attempts = $2,
                        payment_error = $3,
                        next_reconcile_at = NOW() + INTERVAL '60 seconds',
                        updated_at = NOW()
                    WHERE id = $1
                    """,
                    order_id,
                    attempts,
                    f"unverified_manual_review:{res.state.lower()}",
                )
            else:
                backoff = min(10, 1 + attempts)
                await conn.execute(
                    """
                    UPDATE orders
                    SET reconcile_attempts = $2,
                        next_reconcile_at = NOW() + make_interval(secs => $3),
                        updated_at = NOW()
                    WHERE id = $1
                    """,
                    order_id,
                    attempts,
                    float(backoff),
                )
            return 0

        processed += await run_tx_with_deadlock_retry(
            pool, _apply_reconcile, max_retries=settings.max_reserve_retries
        )
    return processed


async def recover_crashed_sagas_once(pool: asyncpg.Pool) -> int:
    """Resume or compensate sagas whose owning replica died (expired lease)."""
    claimed = []
    async with pool.acquire() as conn:
        async with conn.transaction():
            claimed = await conn.fetch(
                """
                SELECT id, status, reservation_id, payment_idempotency_key,
                       customer_lat, customer_lon, requested_items
                FROM orders
                WHERE status IN ('PAYMENT_PENDING', 'PAYMENT_SUCCEEDED')
                  AND lease_expires_at < NOW()
                ORDER BY lease_expires_at ASC
                LIMIT 25
                FOR UPDATE SKIP LOCKED
                """
            )
            if claimed:
                ids = [r["id"] for r in claimed]
                await conn.execute(
                    """
                    UPDATE orders
                    SET lease_owner = $2,
                        lease_expires_at = NOW() + make_interval(secs => $3),
                        updated_at = NOW()
                    WHERE id = ANY($1::UUID[])
                    """,
                    ids,
                    settings.replica_id,
                    float(settings.saga_lease_seconds),
                )

    recovered = 0
    for row in claimed:
        order_id = row["id"]
        demand = (
            json.loads(row["requested_items"])
            if isinstance(row["requested_items"], str)
            else dict(row["requested_items"])
        )

        if row["status"] == "PAYMENT_SUCCEEDED":
            async def _recover_succeeded(conn: asyncpg.Connection) -> int:
                order = await conn.fetchrow(
                    "SELECT * FROM orders WHERE id = $1 FOR UPDATE", order_id
                )
                if order is not None and order["status"] == "PAYMENT_SUCCEEDED":
                    await finalize_allocation_and_confirm(
                        conn,
                        order_id,
                        order["reservation_id"],
                        demand,
                        float(order["customer_lat"]),
                        float(order["customer_lon"]),
                    )
                    order = await conn.fetchrow("SELECT * FROM orders WHERE id = $1", order_id)
                    await finish_idempotency_if_pending(conn, order)
                    return 1
                return 0

            recovered += await run_tx_with_deadlock_retry(
                pool, _recover_succeeded, max_retries=settings.max_reserve_retries
            )

        elif row["status"] == "PAYMENT_PENDING":
            res = await query_payment_status(row["payment_idempotency_key"])

            async def _recover_pending(conn: asyncpg.Connection) -> int:
                order = await conn.fetchrow(
                    "SELECT * FROM orders WHERE id = $1 FOR UPDATE", order_id
                )
                if (
                    order is None
                    or order["status"] != "PAYMENT_PENDING"
                    or order["lease_owner"] != settings.replica_id
                ):
                    return 0

                if res.state == "CHARGED":
                    await conn.execute(
                        """
                        UPDATE orders
                        SET status = 'PAYMENT_SUCCEEDED',
                            payment_tx_id = COALESCE($2, payment_tx_id),
                            updated_at = NOW()
                        WHERE id = $1
                        """,
                        order_id,
                        res.tx_id,
                    )
                    await finalize_allocation_and_confirm(
                        conn,
                        order_id,
                        order["reservation_id"],
                        demand,
                        float(order["customer_lat"]),
                        float(order["customer_lon"]),
                    )
                    order = await conn.fetchrow("SELECT * FROM orders WHERE id = $1", order_id)
                    await finish_idempotency_if_pending(conn, order)
                    return 1

                if res.state in ("DECLINED", "NOT_CHARGED"):
                    await _compensate_order(
                        conn,
                        order_id,
                        order["reservation_id"],
                        "PAYMENT_DECLINED",
                        res.error or f"recovered_{res.state.lower()}",
                    )
                    order = await conn.fetchrow("SELECT * FROM orders WHERE id = $1", order_id)
                    await finish_idempotency_if_pending(conn, order)
                    return 1

                if res.state == "NOT_FOUND":
                    await _compensate_order(
                        conn,
                        order_id,
                        order["reservation_id"],
                        "FAILED",
                        res.error or "recovered_charge_not_attempted",
                    )
                    order = await conn.fetchrow("SELECT * FROM orders WHERE id = $1", order_id)
                    await finish_idempotency_if_pending(conn, order)
                    return 1

                # PENDING or UNREACHABLE: never treat lack of response as decline; retain hold and reconcile.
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
                    f"recovered_{res.state.lower()}",
                )
                order = await conn.fetchrow("SELECT * FROM orders WHERE id = $1", order_id)
                await finish_idempotency_if_pending(conn, order)
                return 1

            recovered += await run_tx_with_deadlock_retry(
                pool, _recover_pending, max_retries=settings.max_reserve_retries
            )

    # Also finalize expired IN_PROGRESS idempotency keys whose order already reached terminal/unknown status
    # (e.g., if owner replica crashed mid-idempotency persistence right after committing CONFIRMED).
    async def _recover_dangling_idempotency(conn: asyncpg.Connection) -> int:
        dangling = await conn.fetch(
            """
            SELECT o.*
            FROM orders o
            JOIN idempotency_keys ik
              ON ik.idempotency_key = o.idempotency_key
             AND ik.method = o.idempotency_method
             AND ik.path = o.idempotency_path
            WHERE ik.status = 'IN_PROGRESS'
              AND ik.lease_expires_at < NOW()
              AND o.status IN ('CONFIRMED', 'PAYMENT_DECLINED', 'FAILED', 'PAYMENT_UNKNOWN')
            ORDER BY ik.lease_expires_at ASC
            LIMIT 25
            FOR UPDATE OF o SKIP LOCKED
            """
        )
        for order in dangling:
            await finish_idempotency_if_pending(conn, order)
        return len(dangling)

    recovered += await run_tx_with_deadlock_retry(
        pool, _recover_dangling_idempotency, max_retries=settings.max_reserve_retries
    )

    return recovered


async def run_periodic_worker(name: str, interval: float, fn, pool: asyncpg.Pool, stop_event: asyncio.Event) -> None:
    """Resilient async background loop that survives transient errors without crashing replica."""
    while not stop_event.is_set():
        try:
            count = await fn(pool)
            if count > 0:
                logger.info("%s processed %d item(s) on %s", name, count, settings.replica_id)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Error in %s on %s", name, settings.replica_id)

        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval)
        except asyncio.TimeoutError:
            pass
