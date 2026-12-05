"""FastAPI HTTP route handlers for inventory, reservations, checkout, and explanations."""

from __future__ import annotations

from typing import Any, Optional
from uuid import UUID

from fastapi import APIRouter, Header, HTTPException, Query
from fastapi.responses import JSONResponse

from app.config import settings
from app.db import get_pool
from app.idempotency import (
    IdempotencyInFlightTimeoutError,
    IdempotencyPayloadMismatchError,
    acquire_idempotency,
    compute_request_hash,
    release_idempotency_on_crash_recovery,
)
from app.inventory import fetch_candidate_nodes
from app.models import CheckoutRequest, PlanRequest, ReserveRequest, SeedRequest
from app.optimizer import normalize_demand, solve_optimal_allocation
from app.saga import (
    build_order_payload,
    create_reservation,
    execute_checkout,
    release_reservation,
)

router = APIRouter()


def _require_idempotency_key(idempotency_key: Optional[str]) -> str:
    if not idempotency_key or not idempotency_key.strip():
        raise HTTPException(
            status_code=400,
            detail={"error": "MISSING_IDEMPOTENCY_KEY", "message": "Idempotency-Key header is required"},
        )
    return idempotency_key.strip()


@router.get("/health")
async def health() -> dict[str, Any]:
    pool = get_pool()
    async with pool.acquire() as conn:
        await conn.fetchval("SELECT 1")
    return {"status": "ok", "replica_id": settings.replica_id, "db": "ok"}


@router.post("/admin/seed")
async def seed_inventory(req: SeedRequest) -> dict[str, Any]:
    """Seed nodes and sharded inventory (used by test harness and data generator)."""
    pool = get_pool()
    async with pool.acquire() as conn:
        async with conn.transaction():
            if req.reset:
                await conn.execute(
                    """
                    TRUNCATE TABLE
                        allocations,
                        orders,
                        reservation_lines,
                        reservations,
                        idempotency_keys,
                        inventory_shards,
                        inventory_nodes,
                        nodes
                    RESTART IDENTITY CASCADE
                    """
                )

            if req.nodes:
                await conn.executemany(
                    """
                    INSERT INTO nodes (node_id, node_type, lat, lon)
                    VALUES ($1, $2, $3, $4)
                    ON CONFLICT (node_id) DO UPDATE
                    SET node_type = EXCLUDED.node_type,
                        lat = EXCLUDED.lat,
                        lon = EXCLUDED.lon
                    """,
                    [(n.node_id, n.node_type, n.lat, n.lon) for n in req.nodes],
                )

            node_rows = []
            shard_rows = []
            for item in req.inventory:
                initial_sellable = max(0, item.on_hand - item.safety_stock)
                k = item.shard_count
                node_rows.append(
                    (
                        item.sku_id,
                        item.node_id,
                        item.on_hand,
                        item.safety_stock,
                        initial_sellable,
                        k,
                    )
                )
                base_qty, rem = divmod(initial_sellable, k)
                for sid in range(k):
                    q = base_qty + (1 if sid < rem else 0)
                    shard_rows.append((item.sku_id, item.node_id, sid, q, q, 0, 0))

            if node_rows:
                # If re-seeding without full reset, clear old shards for replaced (sku, node)
                await conn.executemany(
                    """
                    DELETE FROM inventory_shards
                    WHERE sku_id = $1 AND node_id = $2
                    """,
                    [(r[0], r[1]) for r in node_rows],
                )
                await conn.executemany(
                    """
                    INSERT INTO inventory_nodes (
                        sku_id, node_id, on_hand_initial, safety_stock, initial_sellable, shard_count
                    )
                    VALUES ($1, $2, $3, $4, $5, $6)
                    ON CONFLICT (sku_id, node_id) DO UPDATE
                    SET on_hand_initial = EXCLUDED.on_hand_initial,
                        safety_stock = EXCLUDED.safety_stock,
                        initial_sellable = EXCLUDED.initial_sellable,
                        shard_count = EXCLUDED.shard_count
                    """,
                    node_rows,
                )
                await conn.executemany(
                    """
                    INSERT INTO inventory_shards (
                        sku_id, node_id, shard_id, initial_sellable, available, reserved, sold
                    )
                    VALUES ($1, $2, $3, $4, $5, $6, $7)
                    """,
                    shard_rows,
                )
            await conn.execute("ANALYZE nodes; ANALYZE inventory_nodes; ANALYZE inventory_shards;")

    return {
        "status": "seeded",
        "nodes": len(req.nodes),
        "inventory_entries": len(req.inventory),
        "shards_created": len(shard_rows),
    }


@router.get("/inventory")
async def get_inventory(
    sku_id: Optional[str] = Query(default=None),
    node_id: Optional[str] = Query(default=None),
) -> dict[str, Any]:
    """Query current aggregated stock and conservation totals."""
    pool = get_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT
                inod.sku_id,
                inod.node_id,
                n.node_type,
                inod.on_hand_initial,
                inod.safety_stock,
                inod.initial_sellable,
                inod.shard_count,
                SUM(s.available)::INT AS available,
                SUM(s.reserved)::INT AS reserved,
                SUM(s.sold)::INT AS sold
            FROM inventory_nodes inod
            JOIN nodes n ON n.node_id = inod.node_id
            JOIN inventory_shards s ON s.sku_id = inod.sku_id AND s.node_id = inod.node_id
            WHERE ($1::TEXT IS NULL OR inod.sku_id = $1)
              AND ($2::TEXT IS NULL OR inod.node_id = $2)
            GROUP BY inod.sku_id, inod.node_id, n.node_type,
                     inod.on_hand_initial, inod.safety_stock, inod.initial_sellable, inod.shard_count
            ORDER BY inod.sku_id ASC, inod.node_id ASC
            """,
            sku_id,
            node_id,
        )

    items = []
    totals = {"initial_sellable": 0, "available": 0, "reserved": 0, "sold": 0}
    for r in rows:
        item = {
            "sku_id": r["sku_id"],
            "node_id": r["node_id"],
            "node_type": r["node_type"],
            "on_hand_initial": int(r["on_hand_initial"]),
            "safety_stock": int(r["safety_stock"]),
            "initial": int(r["initial_sellable"]),
            "available": int(r["available"]),
            "reserved": int(r["reserved"]),
            "sold": int(r["sold"]),
            "shard_count": int(r["shard_count"]),
        }
        items.append(item)
        totals["initial_sellable"] += item["initial"]
        totals["available"] += item["available"]
        totals["reserved"] += item["reserved"]
        totals["sold"] += item["sold"]

    return {"items": items, "totals": totals}


@router.get("/inventory/{sku_id}/{node_id}")
async def get_inventory_detail(sku_id: str, node_id: str) -> dict[str, Any]:
    """Return node-level and per-shard stock counters for a specific (sku, node)."""
    pool = get_pool()
    async with pool.acquire() as conn:
        head = await conn.fetchrow(
            """
            SELECT inod.*, n.node_type
            FROM inventory_nodes inod
            JOIN nodes n ON n.node_id = inod.node_id
            WHERE inod.sku_id = $1 AND inod.node_id = $2
            """,
            sku_id,
            node_id,
        )
        if head is None:
            raise HTTPException(status_code=404, detail={"error": "INVENTORY_NOT_FOUND"})
        shards = await conn.fetch(
            """
            SELECT shard_id, initial_sellable, available, reserved, sold
            FROM inventory_shards
            WHERE sku_id = $1 AND node_id = $2
            ORDER BY shard_id ASC
            """,
            sku_id,
            node_id,
        )
    return {
        "sku_id": sku_id,
        "node_id": node_id,
        "node_type": head["node_type"],
        "on_hand_initial": int(head["on_hand_initial"]),
        "safety_stock": int(head["safety_stock"]),
        "initial": int(head["initial_sellable"]),
        "available": sum(int(s["available"]) for s in shards),
        "reserved": sum(int(s["reserved"]) for s in shards),
        "sold": sum(int(s["sold"]) for s in shards),
        "shards": [dict(s) for s in shards],
    }


@router.post("/allocations/plan")
async def preview_allocation_plan(req: PlanRequest) -> dict[str, Any]:
    """Read-only preview of optimal allocation and 'why this node' explanation."""
    demand = normalize_demand([(i.sku_id, i.qty) for i in req.items])
    pool = get_pool()
    async with pool.acquire() as conn:
        candidates = await fetch_candidate_nodes(
            conn, list(demand.keys()), req.customer_lat, req.customer_lon
        )
    plan = solve_optimal_allocation(
        demand,
        candidates,
        max_nodes_visited=settings.optimizer_max_nodes_visited,
        time_budget_ms=settings.optimizer_time_budget_ms,
    )
    return {
        "feasible": plan.feasible,
        "shipments_count": plan.shipments_count,
        "total_distance_km": plan.total_distance_km,
        "assignments": [
            {
                "sku_id": a.sku_id,
                "node_id": a.node_id,
                "qty": a.qty,
                "distance_km": a.distance_km,
            }
            for a in plan.assignments
        ],
        "explanation": plan.explanation,
    }


@router.post("/reservations")
async def post_reservation(
    req: ReserveRequest,
    idempotency_key: Optional[str] = Header(default=None, alias="Idempotency-Key"),
) -> JSONResponse:
    key = _require_idempotency_key(idempotency_key)
    pool = get_pool()
    req_hash = compute_request_hash(req.model_dump(mode="json"))

    try:
        role, cached = await acquire_idempotency(pool, key, "POST", "/reservations", req_hash)
    except IdempotencyPayloadMismatchError as exc:
        return JSONResponse(status_code=422, content={"error": "IDEMPOTENCY_CONFLICT", "message": str(exc)})
    except IdempotencyInFlightTimeoutError as exc:
        return JSONResponse(status_code=504, content={"error": "IDEMPOTENCY_IN_FLIGHT_TIMEOUT", "message": str(exc)})

    if role == "REPLAY" and cached is not None:
        return JSONResponse(status_code=cached[0], content=cached[1])

    try:
        status_code, body = await create_reservation(pool, req, key, "POST", "/reservations")
        return JSONResponse(status_code=status_code, content=body)
    except Exception:
        await release_idempotency_on_crash_recovery(pool, key, "POST", "/reservations")
        raise


@router.get("/reservations/{reservation_id}")
async def get_reservation(reservation_id: UUID) -> dict[str, Any]:
    pool = get_pool()
    async with pool.acquire() as conn:
        res = await conn.fetchrow("SELECT * FROM reservations WHERE id = $1", reservation_id)
        if res is None:
            raise HTTPException(status_code=404, detail={"error": "RESERVATION_NOT_FOUND"})
        lines = await conn.fetch(
            """
            SELECT sku_id, node_id, SUM(qty)::INT AS qty
            FROM reservation_lines
            WHERE reservation_id = $1
            GROUP BY sku_id, node_id
            ORDER BY node_id ASC, sku_id ASC
            """,
            reservation_id,
        )
    return {
        "reservation_id": str(res["id"]),
        "status": res["status"],
        "expires_at": res["expires_at"].isoformat(),
        "lines": [dict(l) for l in lines],
    }


@router.delete("/reservations/{reservation_id}")
async def delete_reservation(
    reservation_id: UUID,
    idempotency_key: Optional[str] = Header(default=None, alias="Idempotency-Key"),
) -> JSONResponse:
    key = _require_idempotency_key(idempotency_key)
    path = f"/reservations/{reservation_id}"
    pool = get_pool()
    req_hash = compute_request_hash({"reservation_id": str(reservation_id)})

    try:
        role, cached = await acquire_idempotency(pool, key, "DELETE", path, req_hash)
    except IdempotencyPayloadMismatchError as exc:
        return JSONResponse(status_code=422, content={"error": "IDEMPOTENCY_CONFLICT", "message": str(exc)})
    except IdempotencyInFlightTimeoutError as exc:
        return JSONResponse(status_code=504, content={"error": "IDEMPOTENCY_IN_FLIGHT_TIMEOUT", "message": str(exc)})

    if role == "REPLAY" and cached is not None:
        return JSONResponse(status_code=cached[0], content=cached[1])

    try:
        status_code, body = await release_reservation(pool, reservation_id, key, "DELETE", path)
        return JSONResponse(status_code=status_code, content=body)
    except Exception:
        await release_idempotency_on_crash_recovery(pool, key, "DELETE", path)
        raise


@router.post("/checkout")
async def post_checkout(
    req: CheckoutRequest,
    idempotency_key: Optional[str] = Header(default=None, alias="Idempotency-Key"),
    chaos_pause_before_ms: int = Header(default=0, alias="X-Chaos-Pause-Before-Payment-Ms"),
    chaos_pause_ms: int = Header(default=0, alias="X-Chaos-Pause-After-Payment-Ms"),
    chaos_pause_during_confirm_ms: int = Header(
        default=0, alias="X-Chaos-Pause-During-Confirm-Ms"
    ),
    chaos_pause_before_idem_ms: int = Header(
        default=0, alias="X-Chaos-Pause-Before-Idem-Persist-Ms"
    ),
) -> JSONResponse:
    key = _require_idempotency_key(idempotency_key)
    pool = get_pool()
    req_hash = compute_request_hash(req.model_dump(mode="json"))

    try:
        role, cached = await acquire_idempotency(pool, key, "POST", "/checkout", req_hash)
    except IdempotencyPayloadMismatchError as exc:
        return JSONResponse(status_code=422, content={"error": "IDEMPOTENCY_CONFLICT", "message": str(exc)})
    except IdempotencyInFlightTimeoutError as exc:
        return JSONResponse(status_code=504, content={"error": "IDEMPOTENCY_IN_FLIGHT_TIMEOUT", "message": str(exc)})

    if role == "REPLAY" and cached is not None:
        return JSONResponse(status_code=cached[0], content=cached[1])

    try:
        status_code, body = await execute_checkout(
            pool,
            req,
            key,
            "POST",
            "/checkout",
            chaos_pause_before_payment_ms=chaos_pause_before_ms,
            chaos_pause_after_payment_ms=chaos_pause_ms,
            chaos_pause_during_confirm_ms=chaos_pause_during_confirm_ms,
            chaos_pause_before_idem_ms=chaos_pause_before_idem_ms,
        )
        return JSONResponse(status_code=status_code, content=body)
    except Exception:
        await release_idempotency_on_crash_recovery(pool, key, "POST", "/checkout")
        raise


@router.get("/orders/{order_id}")
async def get_order(order_id: UUID) -> dict[str, Any]:
    pool = get_pool()
    async with pool.acquire() as conn:
        row = await conn.fetchrow("SELECT id FROM orders WHERE id = $1", order_id)
        if row is None:
            raise HTTPException(status_code=404, detail={"error": "ORDER_NOT_FOUND"})
        return await build_order_payload(conn, order_id)


@router.get("/orders/{order_id}/allocation-explanation")
async def get_allocation_explanation(order_id: UUID) -> dict[str, Any]:
    """Level 3 API: Detailed explanation of why chosen nodes were selected vs rejected."""
    pool = get_pool()
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT id, status, allocation_explanation FROM orders WHERE id = $1",
            order_id,
        )
        if row is None:
            raise HTTPException(status_code=404, detail={"error": "ORDER_NOT_FOUND"})
        if row["allocation_explanation"] is None:
            return {
                "order_id": str(order_id),
                "status": row["status"],
                "explanation": None,
                "message": "Order has no committed fulfilment allocation yet",
            }
        import json

        expl = (
            json.loads(row["allocation_explanation"])
            if isinstance(row["allocation_explanation"], str)
            else row["allocation_explanation"]
        )
        return {
            "order_id": str(order_id),
            "status": row["status"],
            "explanation": expl,
        }
