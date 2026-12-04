"""Level 2 benchmark: compares Split-Shipment Rate of Greedy vs Bounded Branch-and-Bound."""

from __future__ import annotations

import json
import random
import sys

from app.optimizer import (
    NodeCandidate,
    haversine_km,
    solve_greedy_nearest_line,
    solve_optimal_allocation,
)
from harness.generator import generate_flash_sale_dataset


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, int(round((pct / 100.0) * (len(sorted_vals) - 1))))
    return round(sorted_vals[idx], 3)


def run_benchmark(num_carts: int = 200, seed: int = 99) -> dict:
    rng = random.Random(seed)
    dataset = generate_flash_sale_dataset(seed=2026, target_sellable_units=1200)
    node_meta = {n["node_id"]: n for n in dataset["nodes"]}

    # Build static snapshot of sellable availability per node
    stock_by_node: dict[str, dict[str, int]] = {}
    skus_available: set[str] = set()
    for row in dataset["inventory"]:
        sellable = max(0, row["on_hand"] - row["safety_stock"])
        if sellable > 0:
            stock_by_node.setdefault(row["node_id"], {})[row["sku_id"]] = sellable
            skus_available.add(row["sku_id"])

    all_skus = sorted(skus_available)
    greedy_splits = 0
    opt_splits = 0
    greedy_total_ships = 0
    opt_total_ships = 0
    greedy_total_dist = 0.0
    opt_total_dist = 0.0
    strictly_better_carts = 0
    solve_times: list[float] = []
    feasible_carts = 0

    for _ in range(num_carts):
        clat = 12.9716 + rng.uniform(-0.3, 0.3)
        clon = 77.5946 + rng.uniform(-0.3, 0.3)
        cart_skus = rng.sample(all_skus, k=rng.randint(2, 5))
        demand = {s: 1 for s in cart_skus}

        cands = []
        for nid, avail in stock_by_node.items():
            sub = {s: avail[s] for s in cart_skus if s in avail}
            if not sub:
                continue
            nm = node_meta[nid]
            cands.append(
                NodeCandidate(
                    node_id=nid,
                    node_type=nm["node_type"],
                    distance_km=haversine_km(clat, clon, nm["lat"], nm["lon"]),
                    available_by_sku=sub,
                )
            )

        ok_g, g_ships, g_dist, _ = solve_greedy_nearest_line(demand, cands)
        plan = solve_optimal_allocation(demand, cands)
        if not ok_g or not plan.feasible:
            continue

        feasible_carts += 1
        solve_times.append(plan.solve_time_ms)
        greedy_total_ships += g_ships
        opt_total_ships += plan.shipments_count
        greedy_total_dist += g_dist
        opt_total_dist += plan.total_distance_km

        if g_ships > 1:
            greedy_splits += 1
        if plan.shipments_count > 1:
            opt_splits += 1
        if plan.shipments_count < g_ships:
            strictly_better_carts += 1
        assert plan.shipments_count <= g_ships, "Optimizer should never produce more shipments than greedy!"

    solve_times.sort()
    report = {
        "feasible_carts_evaluated": feasible_carts,
        "greedy_split_shipment_rate_pct": round(100.0 * greedy_splits / feasible_carts, 2),
        "optimizer_split_shipment_rate_pct": round(100.0 * opt_splits / feasible_carts, 2),
        "greedy_avg_shipments": round(greedy_total_ships / feasible_carts, 3),
        "optimizer_avg_shipments": round(opt_total_ships / feasible_carts, 3),
        "shipments_saved_total": greedy_total_ships - opt_total_ships,
        "carts_with_fewer_shipments": strictly_better_carts,
        "greedy_avg_distance_km": round(greedy_total_dist / feasible_carts, 2),
        "optimizer_avg_distance_km": round(opt_total_dist / feasible_carts, 2),
        "solve_time_ms": {
            "p50": _percentile(solve_times, 50),
            "p95": _percentile(solve_times, 95),
            "max": round(max(solve_times), 3) if solve_times else 0.0,
        },
    }
    print(json.dumps(report, indent=2))
    if report["optimizer_split_shipment_rate_pct"] >= report["greedy_split_shipment_rate_pct"]:
        print("ERROR: Optimizer did not beat greedy split-shipment rate!", file=sys.stderr)
        sys.exit(1)
    return report


if __name__ == "__main__":
    run_benchmark()
