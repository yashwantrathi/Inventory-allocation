"""Set-cover fulfilment allocation optimizer with greedy baseline and explanation API."""

from __future__ import annotations

from dataclasses import dataclass, field
import math
import time
from typing import Any


EARTH_RADIUS_KM = 6371.0


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Compute great-circle distance in kilometers between two coordinates."""
    if lat1 == lat2 and lon1 == lon2:
        return 0.0
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = (
        math.sin(dphi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2.0) ** 2
    )
    return 2.0 * EARTH_RADIUS_KM * math.asin(min(1.0, math.sqrt(a)))


@dataclass(frozen=True)
class NodeCandidate:
    """Availability snapshot of a single fulfilment node for the requested SKUs."""

    node_id: str
    node_type: str
    distance_km: float
    available_by_sku: dict[str, int]
    on_hand_by_sku: dict[str, int] = field(default_factory=dict)
    safety_stock_by_sku: dict[str, int] = field(default_factory=dict)
    shard_count_by_sku: dict[str, int] = field(default_factory=dict)


@dataclass(frozen=True)
class AllocationAssignment:
    sku_id: str
    node_id: str
    qty: int
    distance_km: float


@dataclass
class AllocationPlan:
    feasible: bool
    shipments_count: int
    total_distance_km: float
    assignments: list[AllocationAssignment]
    search_status: str
    nodes_explored: int
    solve_time_ms: float
    explanation: dict[str, Any] = field(default_factory=dict)


def normalize_demand(items: list[tuple[str, int]]) -> dict[str, int]:
    """Aggregate line items by SKU ID in deterministic order."""
    demand: dict[str, int] = {}
    for sku_id, qty in items:
        if qty > 0:
            demand[sku_id] = demand.get(sku_id, 0) + qty
    return dict(sorted(demand.items()))


def _materialize_assignments(
    demand: dict[str, int],
    selected_nodes: list[NodeCandidate],
) -> tuple[list[AllocationAssignment], float]:
    """Assign exact unit quantities across a chosen node set ordered nearest-first."""
    ordered = sorted(selected_nodes, key=lambda n: (n.distance_km, n.node_id))
    remaining = dict(demand)
    assignments: list[AllocationAssignment] = []
    used_nodes: set[str] = set()
    total_dist = 0.0

    for node in ordered:
        node_used = False
        for sku_id in sorted(remaining.keys()):
            need = remaining[sku_id]
            if need <= 0:
                continue
            avail = node.available_by_sku.get(sku_id, 0)
            if avail <= 0:
                continue
            take = min(need, avail)
            remaining[sku_id] -= take
            assignments.append(
                AllocationAssignment(
                    sku_id=sku_id,
                    node_id=node.node_id,
                    qty=take,
                    distance_km=round(node.distance_km, 4),
                )
            )
            node_used = True
        if node_used and node.node_id not in used_nodes:
            used_nodes.add(node.node_id)
            total_dist += node.distance_km
        if all(v == 0 for v in remaining.values()):
            break

    return assignments, round(total_dist, 4)


def solve_greedy_nearest_line(
    demand: dict[str, int],
    candidates: list[NodeCandidate],
) -> tuple[bool, int, float, list[AllocationAssignment]]:
    """Baseline greedy algorithm: satisfy each SKU line independently from nearest nodes."""
    if not demand:
        return True, 0, 0.0, []

    sorted_nodes = sorted(candidates, key=lambda n: (n.distance_km, n.node_id))
    node_by_id = {n.node_id: n for n in candidates}
    used_node_ids: set[str] = set()
    assignments: list[AllocationAssignment] = []

    for sku_id in sorted(demand.keys()):
        need = demand[sku_id]
        for node in sorted_nodes:
            avail = node.available_by_sku.get(sku_id, 0)
            if avail <= 0:
                continue
            take = min(need, avail)
            need -= take
            used_node_ids.add(node.node_id)
            assignments.append(
                AllocationAssignment(
                    sku_id=sku_id,
                    node_id=node.node_id,
                    qty=take,
                    distance_km=round(node.distance_km, 4),
                )
            )
            if need == 0:
                break
        if need > 0:
            return False, 0, 0.0, []

    total_dist = round(sum(node_by_id[nid].distance_km for nid in used_node_ids), 4)
    return True, len(used_node_ids), total_dist, assignments


def _solve_greedy_max_coverage(
    demand: dict[str, int],
    candidates: list[NodeCandidate],
) -> tuple[bool, list[NodeCandidate], float]:
    """Heuristic upper bound: iteratively pick node covering most remaining demand."""
    remaining = dict(demand)
    chosen: list[NodeCandidate] = []
    chosen_ids: set[str] = set()

    while any(v > 0 for v in remaining.values()):
        best_node: NodeCandidate | None = None
        best_score: tuple[int, int, float, str] | None = None
        for node in candidates:
            if node.node_id in chosen_ids:
                continue
            skus_fully_closed = 0
            units_covered = 0
            for sku_id, need in remaining.items():
                if need <= 0:
                    continue
                avail = node.available_by_sku.get(sku_id, 0)
                if avail > 0:
                    units_covered += min(need, avail)
                    if avail >= need:
                        skus_fully_closed += 1
            if units_covered == 0:
                continue
            score = (
                -skus_fully_closed,
                -units_covered,
                node.distance_km,
                node.node_id,
            )
            if best_score is None or score < best_score:
                best_score = score
                best_node = node
        if best_node is None:
            return False, [], 0.0
        chosen.append(best_node)
        chosen_ids.add(best_node.node_id)
        for sku_id in list(remaining.keys()):
            if remaining[sku_id] > 0:
                take = min(remaining[sku_id], best_node.available_by_sku.get(sku_id, 0))
                remaining[sku_id] -= take

    dist = sum(n.distance_km for n in chosen)
    return True, chosen, dist


def _prune_dominated_candidates(
    demand: dict[str, int],
    candidates: list[NodeCandidate],
) -> list[NodeCandidate]:
    """Filter non-zero candidates and drop strictly dominated nodes safely."""
    useful: list[NodeCandidate] = []
    for node in candidates:
        if any(
            node.available_by_sku.get(sku, 0) > 0 for sku, need in demand.items() if need > 0
        ):
            useful.append(node)

    # Node A strictly dominates Node B if A <= B in distance AND for every SKU
    # where B has stock, A can satisfy the full order demand alone.
    skus = list(demand.keys())
    kept: list[NodeCandidate] = []
    useful_sorted = sorted(useful, key=lambda n: (n.distance_km, n.node_id))
    for i, node_b in enumerate(useful_sorted):
        dominated = False
        for j in range(i):
            node_a = useful_sorted[j]
            # node_a is already <= node_b in distance_km
            covers_all_of_b = True
            for sku in skus:
                avail_b = node_b.available_by_sku.get(sku, 0)
                if avail_b > 0:
                    avail_a = node_a.available_by_sku.get(sku, 0)
                    if avail_a < demand[sku] and avail_a < avail_b:
                        covers_all_of_b = False
                        break
            if covers_all_of_b:
                # Even if B is partially useful, A covers >= min(demand, avail_b) at <= distance.
                # Double check A covers at least as much as B on every SKU:
                if all(
                    min(demand[s], node_a.available_by_sku.get(s, 0))
                    >= min(demand[s], node_b.available_by_sku.get(s, 0))
                    for s in skus
                ):
                    dominated = True
                    break
        if not dominated:
            kept.append(node_b)
    return kept


def solve_optimal_allocation(
    demand: dict[str, int],
    candidates: list[NodeCandidate],
    max_nodes_visited: int = 5000,
    time_budget_ms: float = 20.0,
) -> AllocationPlan:
    """Solve minimum-shipments-first, shortest-distance-second fulfilment allocation."""
    t_start = time.perf_counter()
    clean_demand = {k: v for k, v in sorted(demand.items()) if v > 0}
    if not clean_demand:
        return AllocationPlan(
            feasible=True,
            shipments_count=0,
            total_distance_km=0.0,
            assignments=[],
            search_status="OPTIMAL_EMPTY",
            nodes_explored=0,
            solve_time_ms=0.0,
            explanation={},
        )

    # 1. Global feasibility check
    for sku_id, need in clean_demand.items():
        total_avail = sum(c.available_by_sku.get(sku_id, 0) for c in candidates)
        if total_avail < need:
            elapsed = round((time.perf_counter() - t_start) * 1000.0, 3)
            return AllocationPlan(
                feasible=False,
                shipments_count=0,
                total_distance_km=0.0,
                assignments=[],
                search_status="INFEASIBLE",
                nodes_explored=0,
                solve_time_ms=elapsed,
                explanation=_build_explanation(
                    clean_demand, candidates, [], None, "INFEASIBLE", 0, elapsed
                ),
            )

    # 2. Fast path: single-node optimal solution (1 shipment is globally minimal)
    single_node_winners = [
        c
        for c in candidates
        if all(c.available_by_sku.get(sku, 0) >= need for sku, need in clean_demand.items())
    ]
    if single_node_winners:
        winner = min(single_node_winners, key=lambda n: (n.distance_km, n.node_id))
        assignments, total_dist = _materialize_assignments(clean_demand, [winner])
        greedy_info = solve_greedy_nearest_line(clean_demand, candidates)
        elapsed = round((time.perf_counter() - t_start) * 1000.0, 3)
        return AllocationPlan(
            feasible=True,
            shipments_count=1,
            total_distance_km=total_dist,
            assignments=assignments,
            search_status="OPTIMAL_SINGLE_NODE",
            nodes_explored=1,
            solve_time_ms=elapsed,
            explanation=_build_explanation(
                clean_demand,
                candidates,
                [winner],
                greedy_info,
                "OPTIMAL_SINGLE_NODE",
                1,
                elapsed,
            ),
        )

    # 3. Candidate pruning + upper bound warm start
    pruned = _prune_dominated_candidates(clean_demand, candidates)
    greedy_info = solve_greedy_nearest_line(clean_demand, candidates)
    ok_cov, cov_nodes, cov_dist = _solve_greedy_max_coverage(clean_demand, pruned)

    best_nodes: list[NodeCandidate] = []
    best_count = len(pruned) + 1
    best_dist = float("inf")

    if greedy_info[0]:
        greedy_node_ids = {a.node_id for a in greedy_info[3]}
        node_map = {n.node_id: n for n in candidates}
        best_nodes = [node_map[nid] for nid in sorted(greedy_node_ids)]
        best_count = greedy_info[1]
        best_dist = greedy_info[2]

    if ok_cov and (len(cov_nodes), cov_dist) < (best_count, best_dist):
        best_nodes = list(cov_nodes)
        best_count = len(cov_nodes)
        best_dist = cov_dist

    # 4. Bounded Branch-and-Bound Set Cover
    skus = list(clean_demand.keys())
    sku_idx = {s: idx for idx, s in enumerate(skus)}
    m = len(skus)
    initial_rem = tuple(clean_demand[s] for s in skus)

    # Precompute capped availability vector per candidate
    cand_vecs = [
        tuple(min(clean_demand[s], c.available_by_sku.get(s, 0)) for s in skus)
        for c in pruned
    ]
    n_cands = len(pruned)

    # Precompute suffix max availability per SKU for pruning infeasibility fast
    suffix_sum: list[list[int]] = [[0] * m for _ in range(n_cands + 1)]
    for i in range(n_cands - 1, -1, -1):
        for k in range(m):
            suffix_sum[i][k] = suffix_sum[i + 1][k] + cand_vecs[i][k]

    nodes_explored = 0
    budget_exhausted = False
    chosen_indices: list[int] = []
    used_mask = [False] * n_cands

    # Map each SKU to candidate indices sorted by (coverage_count desc, distance asc)
    cands_for_sku: list[list[int]] = []
    for k in range(m):
        idxs = [i for i in range(n_cands) if cand_vecs[i][k] > 0]
        idxs.sort(
            key=lambda i: (
                -sum(1 for x in cand_vecs[i] if x > 0),
                -sum(cand_vecs[i]),
                pruned[i].distance_km,
                pruned[i].node_id,
            )
        )
        cands_for_sku.append(idxs)

    def search(rem: tuple[int, ...], cur_dist: float) -> None:
        nonlocal best_nodes, best_count, best_dist, nodes_explored, budget_exhausted

        if budget_exhausted:
            return
        nodes_explored += 1
        if nodes_explored >= max_nodes_visited or (
            (nodes_explored & 63) == 0
            and (time.perf_counter() - t_start) * 1000.0 >= time_budget_ms
        ):
            budget_exhausted = True
            return

        depth = len(chosen_indices)
        # All demand satisfied?
        if all(r == 0 for r in rem):
            if (depth, cur_dist) < (best_count, best_dist):
                best_count = depth
                best_dist = cur_dist
                best_nodes = [pruned[i] for i in chosen_indices]
            return

        if depth >= best_count:
            return

        # Compute tight lower bound on additional nodes needed
        rem_skus = [k for k in range(m) if rem[k] > 0]
        max_skus_covered_by_one = 0
        min_nodes_by_qty = 1

        for i in range(n_cands):
            if used_mask[i]:
                continue
            cov = 0
            for k in rem_skus:
                if cand_vecs[i][k] > 0:
                    cov += 1
            if cov > max_skus_covered_by_one:
                max_skus_covered_by_one = cov

        if max_skus_covered_by_one == 0:
            return

        # Check remaining SKU availability & choose MRV SKU (fewest remaining providers)
        mrv_sku = rem_skus[0]
        mrv_options: list[int] | None = None
        for k in rem_skus:
            opts = [i for i in cands_for_sku[k] if not used_mask[i]]
            total_rem_avail = sum(cand_vecs[i][k] for i in opts)
            if total_rem_avail < rem[k]:
                return  # Impossible branch
            max_single = max((cand_vecs[i][k] for i in opts), default=0)
            if max_single > 0:
                needed_k = (rem[k] + max_single - 1) // max_single
                if needed_k > min_nodes_by_qty:
                    min_nodes_by_qty = needed_k
            if mrv_options is None or len(opts) < len(mrv_options):
                mrv_options = opts
                mrv_sku = k

        min_nodes_by_cover = (len(rem_skus) + max_skus_covered_by_one - 1) // max_skus_covered_by_one
        lb_additional = max(min_nodes_by_qty, min_nodes_by_cover)
        lb_total = depth + lb_additional

        if lb_total > best_count:
            return
        if lb_total == best_count and cur_dist >= best_dist:
            return

        assert mrv_options is not None
        # Re-rank options dynamically by how much remaining demand they close
        ranked = sorted(
            mrv_options,
            key=lambda i: (
                -sum(1 for k in rem_skus if cand_vecs[i][k] >= rem[k]),
                -sum(min(rem[k], cand_vecs[i][k]) for k in rem_skus),
                pruned[i].distance_km,
                pruned[i].node_id,
            ),
        )

        for idx in ranked:
            next_dist = cur_dist + pruned[idx].distance_km
            if depth + 1 > best_count or (depth + 1 == best_count and next_dist >= best_dist):
                continue
            new_rem = tuple(max(0, rem[k] - cand_vecs[idx][k]) for k in range(m))
            used_mask[idx] = True
            chosen_indices.append(idx)
            search(new_rem, next_dist)
            chosen_indices.pop()
            used_mask[idx] = False
            if budget_exhausted:
                return

    search(initial_rem, 0.0)

    assignments, final_dist = _materialize_assignments(clean_demand, best_nodes)
    final_shipments = len({a.node_id for a in assignments})
    status = "BOUNDED_BEST" if budget_exhausted else "OPTIMAL_BRANCH_AND_BOUND"
    elapsed = round((time.perf_counter() - t_start) * 1000.0, 3)

    return AllocationPlan(
        feasible=True,
        shipments_count=final_shipments,
        total_distance_km=final_dist,
        assignments=assignments,
        search_status=status,
        nodes_explored=nodes_explored,
        solve_time_ms=elapsed,
        explanation=_build_explanation(
            clean_demand,
            candidates,
            best_nodes,
            greedy_info,
            status,
            nodes_explored,
            elapsed,
        ),
    )


def _build_explanation(
    demand: dict[str, int],
    candidates: list[NodeCandidate],
    chosen_nodes: list[NodeCandidate],
    greedy_info: tuple[bool, int, float, list[AllocationAssignment]] | None,
    search_status: str,
    nodes_explored: int,
    solve_time_ms: float,
) -> dict[str, Any]:
    """Generate structured 'why this node' explanation metadata."""
    chosen_ids = {n.node_id for n in chosen_nodes}
    assignments, total_dist = (
        _materialize_assignments(demand, chosen_nodes) if chosen_nodes else ([], 0.0)
    )
    chosen_by_node: dict[str, list[dict[str, Any]]] = {}
    for a in assignments:
        chosen_by_node.setdefault(a.node_id, []).append({"sku_id": a.sku_id, "qty": a.qty})

    greedy_shipments = greedy_info[1] if greedy_info and greedy_info[0] else None
    greedy_dist = greedy_info[2] if greedy_info and greedy_info[0] else None
    greedy_nodes = (
        sorted({a.node_id for a in greedy_info[3]}) if greedy_info and greedy_info[0] else []
    )

    chosen_details = []
    for node in sorted(chosen_nodes, key=lambda n: (n.distance_km, n.node_id)):
        lines = chosen_by_node.get(node.node_id, [])
        reasons = []
        if len(chosen_nodes) == 1:
            reasons.append(
                f"Single-shipment consolidation: satisfies all {len(demand)} SKU(s) at {round(node.distance_km, 2)} km"
            )
            if greedy_shipments and greedy_shipments > 1:
                reasons.append(
                    f"Beats greedy nearest-line baseline ({greedy_shipments} shipments via {', '.join(greedy_nodes)})"
                )
        else:
            reasons.append(
                f"Part of minimal {len(chosen_nodes)}-shipment set cover ({round(node.distance_km, 2)} km)"
            )
            if greedy_shipments and greedy_shipments > len(chosen_nodes):
                reasons.append(
                    f"Saves {greedy_shipments - len(chosen_nodes)} shipment(s) vs greedy ({greedy_shipments})"
                )
        chosen_details.append(
            {
                "node_id": node.node_id,
                "node_type": node.node_type,
                "distance_km": round(node.distance_km, 4),
                "lines": lines,
                "reasons": reasons,
            }
        )

    rejected = []
    for node in sorted(candidates, key=lambda n: (n.distance_km, n.node_id)):
        if node.node_id in chosen_ids:
            continue
        safety_notes = []
        covered_skus = 0
        for sku_id, need in demand.items():
            avail = node.available_by_sku.get(sku_id, 0)
            on_hand = node.on_hand_by_sku.get(sku_id, avail)
            safety = node.safety_stock_by_sku.get(sku_id, 0)
            if avail > 0:
                covered_skus += 1
            if safety > 0 and on_hand >= need and avail < need:
                safety_notes.append(
                    f"{sku_id}: on_hand={on_hand}, safety_stock={safety} -> sellable={avail} (< needed {need})"
                )
        if not safety_notes and covered_skus == 0:
            continue

        reason_parts = []
        if safety_notes:
            reason_parts.append("Safety stock constraint: " + "; ".join(safety_notes))
        if node.node_id in greedy_nodes and greedy_shipments and greedy_shipments > len(chosen_nodes):
            reason_parts.append(
                f"Would be picked by greedy baseline ({greedy_shipments} shipments) but splits order unnecessarily"
            )
        elif covered_skus < len(demand):
            reason_parts.append(
                f"Partial coverage ({covered_skus}/{len(demand)} SKUs); increases or ties shipments at higher total cost"
            )
        else:
            reason_parts.append(
                f"Covers full cart but farther ({round(node.distance_km, 2)} km vs {round(total_dist, 2)} km)"
            )

        rejected.append(
            {
                "node_id": node.node_id,
                "node_type": node.node_type,
                "distance_km": round(node.distance_km, 4),
                "reason": " | ".join(reason_parts),
            }
        )
        if len(rejected) >= 12:
            break

    shipments_saved = (
        (greedy_shipments - len(chosen_nodes))
        if greedy_shipments is not None and chosen_nodes
        else 0
    )

    return {
        "summary": {
            "shipments_count": len(chosen_nodes),
            "total_distance_km": round(total_dist, 4),
            "baseline_greedy_shipments": greedy_shipments,
            "baseline_greedy_distance_km": greedy_dist,
            "baseline_greedy_nodes": greedy_nodes,
            "shipments_saved_vs_greedy": shipments_saved,
            "search_status": search_status,
            "nodes_explored": nodes_explored,
            "solve_time_ms": solve_time_ms,
        },
        "chosen_allocations": chosen_details,
        "rejected_alternatives": rejected,
    }
