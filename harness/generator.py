"""Omnichannel dataset generator (5 warehouses, 200 stores, 50 scarce SKUs)."""

from __future__ import annotations

import math
import random
from typing import Any

import httpx


KM_PER_DEG_LAT = 111.19492664455873


def km_to_lat(km: float) -> float:
    """Convert north-south distance in km from origin (0, 0) into latitude degrees."""
    return km / KM_PER_DEG_LAT


def generate_flash_sale_dataset(
    seed: int = 2026,
    num_warehouses: int = 5,
    num_stores: int = 200,
    num_skus: int = 50,
    target_sellable_units: int = 1200,
    hot_sku_count: int = 5,
) -> dict[str, Any]:
    """
    Generate 205 nodes (5 warehouses + 200 stores) and 50 scarce SKUs (~1,200 sellable units)
    with store safety stock and sharded hot-SKU counters.
    """
    rng = random.Random(seed)
    center_lat, center_lon = 12.9716, 77.5946

    nodes: list[dict[str, Any]] = []
    for i in range(1, num_warehouses + 1):
        nodes.append(
            {
                "node_id": f"W{i}",
                "node_type": "WAREHOUSE",
                "lat": round(center_lat + rng.uniform(-0.45, 0.45), 6),
                "lon": round(center_lon + rng.uniform(-0.45, 0.45), 6),
            }
        )
    for i in range(1, num_stores + 1):
        nodes.append(
            {
                "node_id": f"S{i:03d}",
                "node_type": "STORE",
                "lat": round(center_lat + rng.uniform(-0.35, 0.35), 6),
                "lon": round(center_lon + rng.uniform(-0.35, 0.35), 6),
            }
        )

    skus = [f"SKU-{i:03d}" for i in range(1, num_skus + 1)]
    warehouses = [n["node_id"] for n in nodes if n["node_type"] == "WAREHOUSE"]
    stores = [n["node_id"] for n in nodes if n["node_type"] == "STORE"]

    # Distribute ~target_sellable_units across SKUs (sparse in stores + deeper in warehouses)
    sellable_alloc: dict[tuple[str, str], int] = {}
    remaining_units = target_sellable_units

    # Seed each SKU across 2-4 warehouses and 4-10 stores so split-shipment cases occur naturally.
    units_per_sku = max(12, target_sellable_units // num_skus)
    for idx, sku in enumerate(skus):
        budget = units_per_sku if idx < num_skus - 1 else max(1, remaining_units)
        budget = min(budget, remaining_units) if remaining_units > 0 else 0
        if budget <= 0:
            break

        chosen_wh = rng.sample(warehouses, k=rng.randint(2, min(4, len(warehouses))))
        chosen_st = rng.sample(stores, k=rng.randint(4, min(10, len(stores))))
        targets = chosen_wh + chosen_st

        # Allocate at least 1 sellable unit to each chosen node until budget is spent
        for t in targets:
            if budget <= 0:
                break
            take = rng.randint(1, min(4 if t.startswith("W") else 2, budget))
            sellable_alloc[(sku, t)] = sellable_alloc.get((sku, t), 0) + take
            budget -= take
            remaining_units -= take

        while budget > 0:
            t = rng.choice(chosen_wh)
            sellable_alloc[(sku, t)] = sellable_alloc.get((sku, t), 0) + 1
            budget -= 1
            remaining_units -= 1

    # Add a few pure safety-stock-only store entries to constantly test safety stock boundary!
    for idx in range(10):
        sku = skus[idx]
        st = stores[(idx * 17) % len(stores)]
        if (sku, st) not in sellable_alloc:
            sellable_alloc[(sku, st)] = 0

    inventory: list[dict[str, Any]] = []
    for (sku, nid), sellable in sorted(sellable_alloc.items()):
        is_store = nid.startswith("S")
        safety = rng.randint(1, 3) if is_store else 0
        is_hot = int(sku.split("-")[1]) <= hot_sku_count
        inventory.append(
            {
                "sku_id": sku,
                "node_id": nid,
                "on_hand": sellable + safety,
                "safety_stock": safety,
                "shard_count": 16 if is_hot else 4,
            }
        )

    return {
        "reset": True,
        "nodes": nodes,
        "inventory": inventory,
        "metadata": {
            "total_nodes": len(nodes),
            "warehouses": len(warehouses),
            "stores": len(stores),
            "skus": len(skus),
            "total_sellable": sum(sellable_alloc.values()),
        },
    }


async def seed_via_api(base_url: str, dataset: dict[str, Any], payment_url: str | None = None) -> dict[str, Any]:
    """Push generated dataset to /admin/seed and optionally reset payment-mock."""
    payload = {
        "reset": dataset.get("reset", True),
        "nodes": dataset["nodes"],
        "inventory": dataset["inventory"],
    }
    async with httpx.AsyncClient(timeout=30.0) as client:
        resp = await client.post(f"{base_url}/admin/seed", json=payload)
        resp.raise_for_status()
        if payment_url:
            pr = await client.post(f"{payment_url}/reset")
            pr.raise_for_status()
        return resp.json()
