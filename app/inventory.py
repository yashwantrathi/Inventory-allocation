"""Sharded inventory persistence, canonical locking, and reservation/allocation movements."""

from __future__ import annotations

import asyncio
import json
import os
import random
from typing import Any
from uuid import UUID

import asyncpg

from app.config import settings
from app.optimizer import (
    AllocationAssignment,
    AllocationPlan,
    NodeCandidate,
    haversine_km,
    solve_optimal_allocation,
)


class InsufficientStockError(Exception):
    """Raised when total online-sellable stock across all nodes cannot cover demand."""


class InsufficientNodeStockError(Exception):
    """Raised when a concurrently contested node ran out between plan and commit."""


async def fetch_candidate_nodes(
    conn: asyncpg.Connection,
    sku_ids: list[str],
    customer_lat: float,
    customer_lon: float,
) -> list[NodeCandidate]:
    """Query aggregated online-sellable stock per (node, sku) for candidate planning."""
    rows = await conn.fetch(
        """
        SELECT
            n.node_id,
            n.node_type,
            n.lat,
            n.lon,
            s.sku_id,
            SUM(s.available)::INT AS available,
            inod.on_hand_initial,
            inod.safety_stock,
            inod.shard_count
        FROM inventory_shards s
        JOIN inventory_nodes inod
          ON inod.sku_id = s.sku_id AND inod.node_id = s.node_id
        JOIN nodes n
          ON n.node_id = s.node_id
        WHERE s.sku_id = ANY($1::TEXT[])
        GROUP BY n.node_id, n.node_type, n.lat, n.lon, s.sku_id,
                 inod.on_hand_initial, inod.safety_stock, inod.shard_count
        ORDER BY n.node_id, s.sku_id
        """,
        sku_ids,
    )

    by_node: dict[str, dict[str, Any]] = {}
    for r in rows:
        nid = r["node_id"]
        entry = by_node.get(nid)
        if entry is None:
            entry = {
                "node_id": nid,
                "node_type": r["node_type"],
                "distance_km": haversine_km(customer_lat, customer_lon, r["lat"], r["lon"]),
                "avail": {},
                "on_hand": {},
                "safety": {},
                "shards": {},
            }
            by_node[nid] = entry
        sku = r["sku_id"]
        entry["avail"][sku] = int(r["available"])
        entry["on_hand"][sku] = int(r["on_hand_initial"])
        entry["safety"][sku] = int(r["safety_stock"])
        entry["shards"][sku] = int(r["shard_count"])

    return [
        NodeCandidate(
            node_id=e["node_id"],
            node_type=e["node_type"],
            distance_km=e["distance_km"],
            available_by_sku=e["avail"],
            on_hand_by_sku=e["on_hand"],
            safety_stock_by_sku=e["safety"],
            shard_count_by_sku=e["shards"],
        )
        for e in by_node.values()
    ]


async def reserve_sharded_plan(
    conn: asyncpg.Connection,
    reservation_id: UUID,
    plan: AllocationPlan,
    shard_counts: dict[tuple[str, str], int] | None = None,
    allow_blocking_fallback: bool = True,
) -> list[tuple[str, str, int, int, float]]:
    """
    Atomically move available -> reserved across sharded counters in canonical order.
    Returns list of (sku_id, node_id, shard_id, qty, distance_km).
    """
    # Collapse any duplicate (sku_id, node_id) entries defensively and sort strictly
    # by (sku_id, node_id) in Python codepoint order (matching Postgres COLLATE "C").
    merged_assignments: dict[tuple[str, str], AllocationAssignment] = {}
    for a in plan.assignments:
        key = (a.sku_id, a.node_id)
        if key not in merged_assignments:
            merged_assignments[key] = a
        else:
            prev = merged_assignments[key]
            merged_assignments[key] = AllocationAssignment(
                sku_id=prev.sku_id,
                node_id=prev.node_id,
                qty=prev.qty + a.qty,
                distance_km=prev.distance_km,
            )
    ordered = sorted(merged_assignments.values(), key=lambda a: (a.sku_id, a.node_id))

    if shard_counts is None:
        pairs_sku = [a.sku_id for a in ordered]
        pairs_node = [a.node_id for a in ordered]
        sc_rows = await conn.fetch(
            """
            SELECT inod.sku_id, inod.node_id, inod.shard_count
            FROM inventory_nodes inod
            JOIN UNNEST($1::TEXT[], $2::TEXT[]) AS t(sku_id, node_id)
              ON inod.sku_id = t.sku_id AND inod.node_id = t.node_id
            """,
            pairs_sku,
            pairs_node,
        )
        shard_counts = {(r["sku_id"], r["node_id"]): int(r["shard_count"]) for r in sc_rows}

    reserved_shards: list[tuple[str, str, int, int, float]] = []

    for a in ordered:
        k = shard_counts.get((a.sku_id, a.node_id), 1)
        picked = False
        if k > 1:
            probe_shard = random.randrange(k)
        else:
            probe_shard = 0

        # Fast path: single-shard atomic decrement with zero cross-shard contention.
        row = await conn.fetchrow(
            """
            UPDATE inventory_shards
            SET available = available - $4,
                reserved  = reserved + $4
            WHERE sku_id = $1
              AND node_id = $2
              AND shard_id = $3
              AND available >= $4
            RETURNING shard_id
            """,
            a.sku_id,
            a.node_id,
            probe_shard,
            a.qty,
        )
        if row is not None:
            reserved_shards.append((a.sku_id, a.node_id, int(row["shard_id"]), a.qty, a.distance_km))
            picked = True

        if not picked and k > 1:
            # Fast path 2: atomically claim any unlocked shard with sufficient stock.
            # Avoids queueing behind another writer or depleted shards on hot SKUs.
            row = await conn.fetchrow(
                """
                WITH candidate AS (
                    SELECT shard_id
                    FROM inventory_shards
                    WHERE sku_id = $1
                      AND node_id = $2
                      AND available >= $3
                    ORDER BY shard_id ASC
                    FOR UPDATE SKIP LOCKED
                    LIMIT 1
                )
                UPDATE inventory_shards s
                SET available = s.available - $3,
                    reserved  = s.reserved + $3
                FROM candidate
                WHERE s.sku_id = $1
                  AND s.node_id = $2
                  AND s.shard_id = candidate.shard_id
                  AND s.available >= $3
                RETURNING s.shard_id
                """,
                a.sku_id,
                a.node_id,
                a.qty,
            )
            if row is not None:
                reserved_shards.append((a.sku_id, a.node_id, int(row["shard_id"]), a.qty, a.distance_km))
                picked = True

        if not picked:
            # Non-blocking multi-shard split first via SKIP LOCKED to avoid lock convoys/deadlocks.
            shards = await conn.fetch(
                """
                SELECT shard_id, available
                FROM inventory_shards
                WHERE sku_id = $1 AND node_id = $2 AND available > 0
                ORDER BY shard_id ASC
                FOR UPDATE SKIP LOCKED
                """,
                a.sku_id,
                a.node_id,
            )
            total_avail = sum(int(s["available"]) for s in shards)
            if total_avail < a.qty:
                if not allow_blocking_fallback:
                    raise InsufficientNodeStockError(
                        f"{a.sku_id}@{a.node_id} unlocked short ({total_avail} < {a.qty})"
                    )
                committed_avail = await conn.fetchval(
                    """
                    SELECT COALESCE(SUM(available), 0)::INT
                    FROM inventory_shards
                    WHERE sku_id = $1 AND node_id = $2
                    """,
                    a.sku_id,
                    a.node_id,
                )
                if int(committed_avail) < a.qty:
                    raise InsufficientNodeStockError(
                        f"{a.sku_id}@{a.node_id} short ({committed_avail} < {a.qty})"
                    )
                shards = await conn.fetch(
                    """
                    SELECT shard_id, available
                    FROM inventory_shards
                    WHERE sku_id = $1 AND node_id = $2 AND available > 0
                    ORDER BY shard_id ASC
                    FOR UPDATE
                    """,
                    a.sku_id,
                    a.node_id,
                )
                total_avail = sum(int(s["available"]) for s in shards)
                if total_avail < a.qty:
                    raise InsufficientNodeStockError(
                        f"{a.sku_id}@{a.node_id} short ({total_avail} < {a.qty})"
                    )

            need = a.qty
            for s in shards:
                avail = int(s["available"])
                if avail <= 0:
                    continue
                take = min(need, avail)
                sid = int(s["shard_id"])
                await conn.execute(
                    """
                    UPDATE inventory_shards
                    SET available = available - $4,
                        reserved  = reserved + $4
                    WHERE sku_id = $1 AND node_id = $2 AND shard_id = $3
                    """,
                    a.sku_id,
                    a.node_id,
                    sid,
                    take,
                )
                reserved_shards.append((a.sku_id, a.node_id, sid, take, a.distance_km))
                need -= take
                if need == 0:
                    break

    await conn.executemany(
        """
        INSERT INTO reservation_lines (reservation_id, sku_id, node_id, shard_id, qty)
        VALUES ($1, $2, $3, $4, $5)
        """,
        [(reservation_id, sku, nid, sid, qty) for sku, nid, sid, qty, _ in reserved_shards],
    )
    return reserved_shards


async def release_reservation_shards(
    conn: asyncpg.Connection,
    reservation_id: UUID,
) -> int:
    """Return all reserved units of a reservation back to available on exact origin shards."""
    lines = await conn.fetch(
        """
        SELECT sku_id, node_id, shard_id, qty
        FROM reservation_lines
        WHERE reservation_id = $1
        ORDER BY sku_id COLLATE "C" ASC, node_id COLLATE "C" ASC, shard_id ASC
        """,
        reservation_id,
    )
    total_released = 0
    for line in lines:
        qty = int(line["qty"])
        await conn.execute(
            """
            UPDATE inventory_shards
            SET reserved  = reserved - $4,
                available = available + $4
            WHERE sku_id = $1 AND node_id = $2 AND shard_id = $3
            """,
            line["sku_id"],
            line["node_id"],
            int(line["shard_id"]),
            qty,
        )
        total_released += qty
    return total_released


async def finalize_allocation_and_confirm(
    conn: asyncpg.Connection,
    order_id: UUID,
    reservation_id: UUID,
    demand: dict[str, int],
    customer_lat: float,
    customer_lon: float,
    chaos_pause_during_confirm_ms: int = 0,
) -> dict[str, Any]:
    """
    Step 3 of saga: consolidate allocation if a strictly better shipment plan exists
    now, otherwise convert the guaranteed reserved shards -> sold and confirm order.
    """
    # Lock reservation header first (same lock hierarchy as expiry/checkout).
    res_row = await conn.fetchrow(
        "SELECT id, status FROM reservations WHERE id = $1 FOR UPDATE",
        reservation_id,
    )
    if res_row is None:
        raise RuntimeError(f"Reservation {reservation_id} missing during allocation")
    if res_row["status"] != "CHECKOUT_IN_PROGRESS":
        raise RuntimeError(
            f"Reservation {reservation_id} cannot be allocated from status {res_row['status']}"
        )

    lines = await conn.fetch(
        """
        SELECT rl.sku_id, rl.node_id, rl.shard_id, rl.qty, n.node_type, n.lat, n.lon
        FROM reservation_lines rl
        JOIN nodes n ON n.node_id = rl.node_id
        WHERE rl.reservation_id = $1
        ORDER BY rl.sku_id COLLATE "C" ASC, rl.node_id COLLATE "C" ASC, rl.shard_id ASC
        """,
        reservation_id,
    )
    if not lines:
        raise RuntimeError(f"Reservation {reservation_id} has zero lines")

    # Compute current reserved shipment baseline
    current_nodes: dict[str, float] = {}
    held_by_sku_node: dict[tuple[str, str], int] = {}
    for l in lines:
        nid = l["node_id"]
        if nid not in current_nodes:
            current_nodes[nid] = haversine_km(customer_lat, customer_lon, l["lat"], l["lon"])
        key = (l["sku_id"], nid)
        held_by_sku_node[key] = held_by_sku_node.get(key, 0) + int(l["qty"])

    current_shipments = len(current_nodes)
    current_dist = round(sum(current_nodes.values()), 4)

    # Check if consolidation across current available + own held stock yields strictly fewer shipments/distance
    rebalanced = False
    final_explanation: dict[str, Any] | None = None
    alloc_rows: list[tuple[UUID, str, str, int, int, float]] = []
    candidates: list[NodeCandidate] | None = None

    if current_shipments > 1:
        candidates = await fetch_candidate_nodes(conn, list(demand.keys()), customer_lat, customer_lon)
        # Virtually include this order's own reserved lines in candidate availability
        augmented: list[NodeCandidate] = []
        for c in candidates:
            new_avail = dict(c.available_by_sku)
            for (sku, nid), held_qty in held_by_sku_node.items():
                if nid == c.node_id:
                    new_avail[sku] = new_avail.get(sku, 0) + held_qty
            augmented.append(
                NodeCandidate(
                    node_id=c.node_id,
                    node_type=c.node_type,
                    distance_km=c.distance_km,
                    available_by_sku=new_avail,
                    on_hand_by_sku=c.on_hand_by_sku,
                    safety_stock_by_sku=c.safety_stock_by_sku,
                )
            )

        better_plan = solve_optimal_allocation(
            demand,
            augmented,
            max_nodes_visited=settings.optimizer_max_nodes_visited,
            time_budget_ms=settings.optimizer_time_budget_ms,
        )
        if better_plan.feasible and (
            better_plan.shipments_count,
            better_plan.total_distance_km,
        ) < (current_shipments, current_dist):
            # Attempt atomic swap inside SAVEPOINT; lock ALL involved (sku_id, node_id)
            # shards in canonical (sku_id, node_id, shard_id) order to prevent deadlocks.
            sp = conn.transaction()
            await sp.start()
            try:
                old_pairs = {(l["sku_id"], l["node_id"]) for l in lines}
                new_pairs = {(a.sku_id, a.node_id) for a in better_plan.assignments}
                all_pairs = sorted(old_pairs | new_pairs)

                locked_shards_by_pair: dict[tuple[str, str], list[dict[str, int]]] = {}
                for p_sku, p_nid in all_pairs:
                    s_rows = await conn.fetch(
                        """
                        SELECT shard_id, available, reserved
                        FROM inventory_shards
                        WHERE sku_id = $1 AND node_id = $2
                        ORDER BY shard_id ASC
                        FOR UPDATE
                        """,
                        p_sku,
                        p_nid,
                    )
                    locked_shards_by_pair[(p_sku, p_nid)] = [
                        {
                            "shard_id": int(sr["shard_id"]),
                            "available": int(sr["available"]),
                            "reserved": int(sr["reserved"]),
                        }
                        for sr in s_rows
                    ]

                # 1. Release old held lines in canonical order (all locks already held)
                for l in lines:
                    sid = int(l["shard_id"])
                    qty = int(l["qty"])
                    await conn.execute(
                        """
                        UPDATE inventory_shards
                        SET reserved  = reserved - $4,
                            available = available + $4
                        WHERE sku_id = $1 AND node_id = $2 AND shard_id = $3
                        """,
                        l["sku_id"],
                        l["node_id"],
                        sid,
                        qty,
                    )
                    for entry in locked_shards_by_pair[(l["sku_id"], l["node_id"])]:
                        if entry["shard_id"] == sid:
                            entry["reserved"] -= qty
                            entry["available"] += qty
                            break

                # 2. Consume new plan directly available -> sold in canonical order
                for a in sorted(better_plan.assignments, key=lambda x: (x.sku_id, x.node_id)):
                    shards = locked_shards_by_pair[(a.sku_id, a.node_id)]
                    if sum(s["available"] for s in shards) < a.qty:
                        raise InsufficientNodeStockError("Concurrent race during consolidation")
                    need = a.qty
                    for s in shards:
                        avail = s["available"]
                        if avail <= 0:
                            continue
                        take = min(need, avail)
                        sid = s["shard_id"]
                        await conn.execute(
                            """
                            UPDATE inventory_shards
                            SET available = available - $4,
                                sold      = sold + $4
                            WHERE sku_id = $1 AND node_id = $2 AND shard_id = $3
                            """,
                            a.sku_id,
                            a.node_id,
                            sid,
                            take,
                        )
                        s["available"] -= take
                        alloc_rows.append(
                            (order_id, a.sku_id, a.node_id, sid, take, a.distance_km)
                        )
                        need -= take
                        if need == 0:
                            break

                await conn.execute(
                    "DELETE FROM reservation_lines WHERE reservation_id = $1",
                    reservation_id,
                )
                await conn.executemany(
                    """
                    INSERT INTO reservation_lines (reservation_id, sku_id, node_id, shard_id, qty)
                    VALUES ($1, $2, $3, $4, $5)
                    """,
                    [
                        (reservation_id, sku, nid, sid, qty)
                        for _, sku, nid, sid, qty, _ in alloc_rows
                    ],
                )
                await sp.commit()
                rebalanced = True
                final_explanation = better_plan.explanation
            except (InsufficientNodeStockError, asyncpg.exceptions.DeadlockDetectedError):
                await sp.rollback()
                alloc_rows.clear()

    if not rebalanced:
        # Build explanation BEFORE acquiring shard row locks to minimize lock duration.
        if candidates is None:
            candidates = await fetch_candidate_nodes(
                conn, list(demand.keys()), customer_lat, customer_lon
            )
        chosen_cands = []
        cand_map = {c.node_id: c for c in candidates}
        for nid, dist in sorted(current_nodes.items(), key=lambda x: (x[1], x[0])):
            base = cand_map.get(nid)
            avail_map = dict(base.available_by_sku) if base else {}
            for (sku, node_id), hq in held_by_sku_node.items():
                if node_id == nid:
                    avail_map[sku] = avail_map.get(sku, 0) + hq
            chosen_cands.append(
                NodeCandidate(
                    node_id=nid,
                    node_type=base.node_type if base else "WAREHOUSE",
                    distance_km=dist,
                    available_by_sku=avail_map,
                    on_hand_by_sku=base.on_hand_by_sku if base else {},
                    safety_stock_by_sku=base.safety_stock_by_sku if base else {},
                )
            )
        from app.optimizer import _build_explanation, solve_greedy_nearest_line

        augmented_for_explain = [
            NodeCandidate(
                node_id=c.node_id,
                node_type=c.node_type,
                distance_km=c.distance_km,
                available_by_sku={
                    sku: c.available_by_sku.get(sku, 0) + held_by_sku_node.get((sku, c.node_id), 0)
                    for sku in demand
                },
                on_hand_by_sku=c.on_hand_by_sku,
                safety_stock_by_sku=c.safety_stock_by_sku,
            )
            for c in candidates
        ]
        greedy_info = solve_greedy_nearest_line(demand, augmented_for_explain)
        final_explanation = _build_explanation(
            demand,
            augmented_for_explain,
            chosen_cands,
            greedy_info,
            "CONFIRMED_FROM_RESERVATION",
            1,
            0.0,
        )

        # Standard guaranteed path: convert exact reserved shards -> sold in canonical order.
        for l in lines:
            qty = int(l["qty"])
            dist = round(current_nodes[l["node_id"]], 4)
            await conn.execute(
                """
                UPDATE inventory_shards
                SET reserved = reserved - $4,
                    sold     = sold + $4
                WHERE sku_id = $1 AND node_id = $2 AND shard_id = $3
                """,
                l["sku_id"],
                l["node_id"],
                int(l["shard_id"]),
                qty,
            )
            alloc_rows.append(
                (order_id, l["sku_id"], l["node_id"], int(l["shard_id"]), qty, dist)
            )

    await conn.executemany(
        """
        INSERT INTO allocations (order_id, sku_id, node_id, shard_id, qty, distance_km)
        VALUES ($1, $2, $3, $4, $5, $6)
        ON CONFLICT (order_id, sku_id, node_id, shard_id) DO NOTHING
        """,
        alloc_rows,
    )

    await conn.execute(
        """
        UPDATE reservations
        SET status = 'CONSUMED', updated_at = NOW()
        WHERE id = $1
        """,
        reservation_id,
    )

    await conn.execute(
        """
        UPDATE orders
        SET status = 'CONFIRMED',
            allocation_explanation = $2::JSONB,
            lease_owner = NULL,
            lease_expires_at = NULL,
            updated_at = NOW()
        WHERE id = $1
        """,
        order_id,
        json.dumps(final_explanation),
    )

    if chaos_pause_during_confirm_ms > 0 and os.getenv("CHAOS_HOOKS_ENABLED", "false").lower() == "true":
        await asyncio.sleep(min(chaos_pause_during_confirm_ms, 10000) / 1000.0)

    return final_explanation or {}
