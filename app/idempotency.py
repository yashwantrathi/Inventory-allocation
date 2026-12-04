"""Idempotency-Key store with in-flight request coalescing and crash-safe lease takeover."""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
from typing import Any, Literal, Optional
from uuid import UUID

import asyncpg

from app.config import settings


class IdempotencyPayloadMismatchError(Exception):
    """Raised when an existing Idempotency-Key is reused with a different request body."""


class IdempotencyInFlightTimeoutError(Exception):
    """Raised when a concurrent duplicate waited longer than timeout for the owner."""


def compute_request_hash(payload: Any) -> str:
    """Deterministic SHA-256 hash of JSON-serializable request payload."""
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


async def acquire_idempotency(
    pool: asyncpg.Pool,
    key: str,
    method: str,
    path: str,
    request_hash: str,
) -> tuple[Literal["OWNER", "REPLAY"], Optional[tuple[int, dict[str, Any]]]]:
    """
    Acquire execution ownership for an Idempotency-Key, or wait for / replay
    an existing execution's exact status code and JSON body.
    """
    deadline = time.monotonic() + settings.idempotency_wait_timeout_seconds

    while True:
        async with pool.acquire() as conn:
            inserted = await conn.fetchrow(
                """
                INSERT INTO idempotency_keys (
                    idempotency_key, method, path, request_hash,
                    status, lease_owner, lease_expires_at
                )
                VALUES (
                    $1, $2, $3, $4,
                    'IN_PROGRESS', $5, NOW() + make_interval(secs => $6)
                )
                ON CONFLICT (idempotency_key, method, path) DO NOTHING
                RETURNING idempotency_key
                """,
                key,
                method,
                path,
                request_hash,
                settings.replica_id,
                float(settings.idempotency_lease_seconds),
            )
            if inserted is not None:
                return "OWNER", None

            row = await conn.fetchrow(
                """
                SELECT request_hash, status, order_id, status_code, response_body,
                       lease_expires_at, (lease_expires_at < NOW()) AS lease_expired
                FROM idempotency_keys
                WHERE idempotency_key = $1 AND method = $2 AND path = $3
                """,
                key,
                method,
                path,
            )

            if row is not None:
                if row["request_hash"] != request_hash:
                    raise IdempotencyPayloadMismatchError(
                        "Idempotency-Key reused with different request payload"
                    )
                if row["status"] == "COMPLETED":
                    body = (
                        json.loads(row["response_body"])
                        if isinstance(row["response_body"], str)
                        else row["response_body"]
                    )
                    return "REPLAY", (int(row["status_code"]), body)

                # If owner replica died BEFORE creating a saga/order, reclaim lease cleanly.
                if row["lease_expired"] and row["order_id"] is None:
                    stolen = await conn.fetchrow(
                        """
                        UPDATE idempotency_keys
                        SET lease_owner = $4,
                            lease_expires_at = NOW() + make_interval(secs => $5),
                            updated_at = NOW()
                        WHERE idempotency_key = $1
                          AND method = $2
                          AND path = $3
                          AND status = 'IN_PROGRESS'
                          AND order_id IS NULL
                          AND lease_expires_at < NOW()
                        RETURNING idempotency_key
                        """,
                        key,
                        method,
                        path,
                        settings.replica_id,
                        float(settings.idempotency_lease_seconds),
                    )
                    if stolen is not None:
                        return "OWNER", None

        if time.monotonic() >= deadline:
            raise IdempotencyInFlightTimeoutError(
                "Timed out waiting for concurrent request with same Idempotency-Key"
            )
        await asyncio.sleep(settings.idempotency_poll_interval_seconds)


async def complete_idempotency(
    conn: asyncpg.Connection,
    key: str,
    method: str,
    path: str,
    status_code: int,
    response_body: dict[str, Any],
    order_id: Optional[UUID] = None,
) -> None:
    """Persist terminal response so all subsequent replays match identically."""
    await conn.execute(
        """
        UPDATE idempotency_keys
        SET status = 'COMPLETED',
            status_code = $4,
            response_body = $5::JSONB,
            order_id = COALESCE($6, order_id),
            lease_owner = NULL,
            lease_expires_at = NULL,
            updated_at = NOW()
        WHERE idempotency_key = $1
          AND method = $2
          AND path = $3
          AND status = 'IN_PROGRESS'
        """,
        key,
        method,
        path,
        status_code,
        json.dumps(response_body, default=str),
        order_id,
    )


async def release_idempotency_on_crash_recovery(
    pool: asyncpg.Pool,
    key: str,
    method: str,
    path: str,
) -> None:
    """Clean up IN_PROGRESS row only when an unhandled non-saga failure occurred before work started."""
    async with pool.acquire() as conn:
        await conn.execute(
            """
            DELETE FROM idempotency_keys
            WHERE idempotency_key = $1
              AND method = $2
              AND path = $3
              AND status = 'IN_PROGRESS'
              AND order_id IS NULL
            """,
            key,
            method,
            path,
        )
