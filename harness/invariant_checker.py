"""Direct PostgreSQL + payment-ledger invariant checker."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from typing import Any

import asyncpg
import httpx


DEFAULT_DB_URL = "postgresql://postgres:postgres@localhost:5432/inventory"
DEFAULT_PAYMENT_URL = "http://localhost:8090"


async def check_invariants(
    db_url: str = DEFAULT_DB_URL,
    payment_url: str | None = DEFAULT_PAYMENT_URL,
    require_zero_reserved: bool = False,
) -> dict[str, Any]:
    """Run all hard correctness invariants directly against PostgreSQL and payment ledger."""
    errors: list[str] = []
    conn = await asyncpg.connect(db_url)
    try:
        # 1. Per-shard conservation: available >= 0, reserved >= 0, sold >= 0, sum == initial
        bad_shards = await conn.fetch(
            """
            SELECT sku_id, node_id, shard_id, initial_sellable, available, reserved, sold
            FROM inventory_shards
            WHERE available < 0
               OR reserved < 0
               OR sold < 0
               OR (available + reserved + sold) <> initial_sellable
            """
        )
        if bad_shards:
            errors.append(f"Shard conservation violated on {len(bad_shards)} rows: {bad_shards[:5]}")

        # 2. Per (sku, node) conservation & safety stock check
        node_rows = await conn.fetch(
            """
            SELECT
                inod.sku_id,
                inod.node_id,
                inod.on_hand_initial,
                inod.safety_stock,
                inod.initial_sellable,
                COALESCE(SUM(s.available), 0)::INT AS available,
                COALESCE(SUM(s.reserved), 0)::INT AS reserved,
                COALESCE(SUM(s.sold), 0)::INT AS sold
            FROM inventory_nodes inod
            LEFT JOIN inventory_shards s
              ON s.sku_id = inod.sku_id AND s.node_id = inod.node_id
            GROUP BY inod.sku_id, inod.node_id, inod.on_hand_initial, inod.safety_stock, inod.initial_sellable
            """
        )
        total_initial = 0
        total_available = 0
        total_reserved = 0
        total_sold = 0

        for r in node_rows:
            init_s = int(r["initial_sellable"])
            avail = int(r["available"])
            resv = int(r["reserved"])
            sold = int(r["sold"])
            on_hand = int(r["on_hand_initial"])
            safety = int(r["safety_stock"])

            total_initial += init_s
            total_available += avail
            total_reserved += resv
            total_sold += sold

            if avail + resv + sold != init_s:
                errors.append(
                    f"Node sum mismatch {r['sku_id']}@{r['node_id']}: "
                    f"{avail}+{resv}+{sold} != {init_s}"
                )
            if on_hand - sold < safety:
                errors.append(
                    f"Safety stock breached {r['sku_id']}@{r['node_id']}: "
                    f"on_hand({on_hand}) - sold({sold}) < safety({safety})"
                )

        if require_zero_reserved and total_reserved != 0:
            errors.append(f"Expected reserved == 0, found total_reserved={total_reserved}")

        # 3. Cross-table check: SUM(allocations) == SUM(inventory_shards.sold) per (sku, node)
        sold_mismatch = await conn.fetch(
            """
            WITH shard_sold AS (
                SELECT sku_id, node_id, SUM(sold)::INT AS sold_qty
                FROM inventory_shards
                GROUP BY sku_id, node_id
            ),
            alloc_sold AS (
                SELECT a.sku_id, a.node_id, SUM(a.qty)::INT AS alloc_qty
                FROM allocations a
                JOIN orders o ON o.id = a.order_id
                WHERE o.status = 'CONFIRMED'
                GROUP BY a.sku_id, a.node_id
            )
            SELECT
                COALESCE(s.sku_id, a.sku_id) AS sku_id,
                COALESCE(s.node_id, a.node_id) AS node_id,
                COALESCE(s.sold_qty, 0) AS sold_qty,
                COALESCE(a.alloc_qty, 0) AS alloc_qty
            FROM shard_sold s
            FULL OUTER JOIN alloc_sold a
              ON s.sku_id = a.sku_id AND s.node_id = a.node_id
            WHERE COALESCE(s.sold_qty, 0) <> COALESCE(a.alloc_qty, 0)
            """
        )
        if sold_mismatch:
            errors.append(f"Sold vs allocations mismatch on {len(sold_mismatch)} pairs: {sold_mismatch[:5]}")

        # 4. Cross-table check: SUM(active/in-flight reservation_lines) == SUM(inventory_shards.reserved)
        resv_mismatch = await conn.fetch(
            """
            WITH shard_res AS (
                SELECT sku_id, node_id, SUM(reserved)::INT AS res_qty
                FROM inventory_shards
                GROUP BY sku_id, node_id
            ),
            line_res AS (
                SELECT rl.sku_id, rl.node_id, SUM(rl.qty)::INT AS line_qty
                FROM reservation_lines rl
                JOIN reservations r ON r.id = rl.reservation_id
                WHERE r.status IN ('ACTIVE', 'CHECKOUT_IN_PROGRESS')
                GROUP BY rl.sku_id, rl.node_id
            )
            SELECT
                COALESCE(s.sku_id, l.sku_id) AS sku_id,
                COALESCE(s.node_id, l.node_id) AS node_id,
                COALESCE(s.res_qty, 0) AS res_qty,
                COALESCE(l.line_qty, 0) AS line_qty
            FROM shard_res s
            FULL OUTER JOIN line_res l
              ON s.sku_id = l.sku_id AND s.node_id = l.node_id
            WHERE COALESCE(s.res_qty, 0) <> COALESCE(l.line_qty, 0)
            """
        )
        if resv_mismatch:
            errors.append(f"Reserved vs reservation_lines mismatch on {len(resv_mismatch)} pairs: {resv_mismatch[:5]}")

        # 5. Every CONFIRMED order has exact allocations matching requested_items
        confirmed_orders = await conn.fetch(
            "SELECT id, requested_items, payment_idempotency_key FROM orders WHERE status = 'CONFIRMED'"
        )
        alloc_rows = await conn.fetch(
            "SELECT order_id, sku_id, SUM(qty)::INT AS qty FROM allocations GROUP BY order_id, sku_id"
        )
        alloc_by_order: dict[Any, dict[str, int]] = {}
        for ar in alloc_rows:
            alloc_by_order.setdefault(ar["order_id"], {})[ar["sku_id"]] = int(ar["qty"])

        confirmed_payment_keys: set[str] = set()
        for co in confirmed_orders:
            confirmed_payment_keys.add(co["payment_idempotency_key"])
            req_items = (
                json.loads(co["requested_items"])
                if isinstance(co["requested_items"], str)
                else dict(co["requested_items"])
            )
            got_items = alloc_by_order.get(co["id"], {})
            if req_items != got_items:
                errors.append(f"Order {co['id']} allocation mismatch: req={req_items}, alloc={got_items}")

        # 6. Declined/failed orders must have zero allocations and released reservations
        bad_declined = await conn.fetch(
            """
            SELECT o.id, o.status, r.status AS res_status, COUNT(a.id) AS alloc_cnt
            FROM orders o
            JOIN reservations r ON r.id = o.reservation_id
            LEFT JOIN allocations a ON a.order_id = o.id
            WHERE o.status IN ('PAYMENT_DECLINED', 'FAILED')
            GROUP BY o.id, o.status, r.status
            HAVING r.status <> 'RELEASED' OR COUNT(a.id) > 0
            """
        )
        if bad_declined:
            errors.append(f"Declined/failed orders leaked allocations or holds: {bad_declined[:5]}")

        # 7. Order status breakdown
        status_counts = {
            r["status"]: int(r["cnt"])
            for r in await conn.fetch("SELECT status, COUNT(*)::INT AS cnt FROM orders GROUP BY status")
        }

        # 8. Optional cross-check with mock payment gateway ledger
        payment_stats = None
        if payment_url:
            async with httpx.AsyncClient(timeout=10.0) as client:
                pr = await client.get(f"{payment_url}/stats")
                if pr.status_code == 200:
                    payment_stats = pr.json()
                    charged_keys = set(payment_stats.get("charged_payment_keys", []))
                    in_flight_rows = await conn.fetch(
                        """
                        SELECT payment_idempotency_key
                        FROM orders
                        WHERE status IN ('PAYMENT_PENDING', 'PAYMENT_SUCCEEDED', 'PAYMENT_UNKNOWN')
                        """
                    )
                    in_flight_keys = {r["payment_idempotency_key"] for r in in_flight_rows}
                    missing_in_pg = (charged_keys - confirmed_payment_keys) - in_flight_keys
                    uncharged_confirmed = confirmed_payment_keys - charged_keys
                    if missing_in_pg or uncharged_confirmed:
                        errors.append(
                            f"Payment ledger mismatch: charged_not_confirmed={len(missing_in_pg)}, "
                            f"confirmed_not_charged={len(uncharged_confirmed)}"
                        )

        return {
            "passed": len(errors) == 0,
            "errors": errors,
            "totals": {
                "initial_sellable": total_initial,
                "available": total_available,
                "reserved": total_reserved,
                "sold": total_sold,
                "conservation_ok": (total_available + total_reserved + total_sold) == total_initial,
            },
            "orders_by_status": status_counts,
            "payment_stats": payment_stats["counts"] if payment_stats else None,
        }
    finally:
        await conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Verify P1 inventory & order invariants")
    parser.add_argument("--db-url", default=DEFAULT_DB_URL)
    parser.add_argument("--payment-url", default=DEFAULT_PAYMENT_URL)
    parser.add_argument("--no-payment-check", action="store_true")
    parser.add_argument("--require-zero-reserved", action="store_true")
    args = parser.parse_args()

    res = asyncio.run(
        check_invariants(
            db_url=args.db_url,
            payment_url=None if args.no_payment_check else args.payment_url,
            require_zero_reserved=args.require_zero_reserved,
        )
    )
    print(json.dumps(res, indent=2))
    if not res["passed"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
