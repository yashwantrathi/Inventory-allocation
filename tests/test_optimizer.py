"""Unit tests for the Set-Cover fulfilment allocation optimizer."""

from app.optimizer import (
    NodeCandidate,
    haversine_km,
    normalize_demand,
    solve_greedy_nearest_line,
    solve_optimal_allocation,
)


def _node(
    nid: str,
    dist_km: float,
    avail: dict[str, int],
    ntype: str = "WAREHOUSE",
    on_hand: dict[str, int] | None = None,
    safety: dict[str, int] | None = None,
) -> NodeCandidate:
    return NodeCandidate(
        node_id=nid,
        node_type=ntype,
        distance_km=dist_km,
        available_by_sku=avail,
        on_hand_by_sku=on_hand or dict(avail),
        safety_stock_by_sku=safety or {},
    )


def test_worked_example_fewest_shipments_beats_greedy():
    """
    Order: 1xA, 1xB, 1xC.
    W1 (10 km) has A, B. S7 (5 km) has C. W2 (40 km) has A, B, C.
    Optimal must pick W2 alone (1 shipment), whereas greedy picks W1 + S7 (2 shipments).
    """
    demand = {"A": 1, "B": 1, "C": 1}
    cands = [
        _node("W1", 10.0, {"A": 1, "B": 1}),
        _node("S7", 5.0, {"C": 1}, ntype="STORE"),
        _node("W2", 40.0, {"A": 1, "B": 1, "C": 1}),
    ]

    ok_g, g_ships, _, _ = solve_greedy_nearest_line(demand, cands)
    assert ok_g and g_ships == 2

    plan = solve_optimal_allocation(demand, cands)
    assert plan.feasible
    assert plan.shipments_count == 1
    assert plan.total_distance_km == 40.0
    assert {a.node_id for a in plan.assignments} == {"W2"}
    assert plan.explanation["summary"]["shipments_saved_vs_greedy"] == 1


def test_adversarial_set_cover_beats_both_greedy_heuristics():
    """
    Max-coverage greedy picks N3 (covers 4 SKUs: A, B, D, E), leaving C and F
    which forces 2 additional nodes (N1 + N2) = 3 shipments.
    Exact branch-and-bound finds {N1, N2} = 2 shipments!
    """
    demand = {"A": 1, "B": 1, "C": 1, "D": 1, "E": 1, "F": 1}
    cands = [
        _node("N3", 5.0, {"A": 1, "B": 1, "D": 1, "E": 1}),
        _node("N1", 15.0, {"A": 1, "B": 1, "C": 1}),
        _node("N2", 15.0, {"D": 1, "E": 1, "F": 1}),
    ]
    plan = solve_optimal_allocation(demand, cands)
    assert plan.feasible
    assert plan.shipments_count == 2
    assert {a.node_id for a in plan.assignments} == {"N1", "N2"}
    assert plan.total_distance_km == 30.0


def test_shortest_distance_tie_break_on_equal_shipments():
    demand = {"A": 2, "B": 1}
    cands = [
        _node("W_FAR", 50.0, {"A": 5, "B": 5}),
        _node("W_NEAR", 12.5, {"A": 2, "B": 1}),
    ]
    plan = solve_optimal_allocation(demand, cands)
    assert plan.feasible
    assert plan.shipments_count == 1
    assert plan.total_distance_km == 12.5
    assert {a.node_id for a in plan.assignments} == {"W_NEAR"}


def test_safety_stock_reflected_in_available_and_explanation():
    """S7 has 3 on-hand with 2 safety stock -> only 1 online-sellable. Order of 2 uses W2."""
    demand = {"A": 2}
    cands = [
        _node("S7", 5.0, {"A": 1}, ntype="STORE", on_hand={"A": 3}, safety={"A": 2}),
        _node("W2", 25.0, {"A": 2}, ntype="WAREHOUSE", on_hand={"A": 2}, safety={"A": 0}),
    ]
    plan = solve_optimal_allocation(demand, cands)
    assert plan.feasible
    assert plan.shipments_count == 1
    assert plan.assignments[0].node_id == "W2"
    assert plan.assignments[0].qty == 2
    rejected_s7 = [r for r in plan.explanation["rejected_alternatives"] if r["node_id"] == "S7"]
    assert rejected_s7
    assert "Safety stock constraint" in rejected_s7[0]["reason"]


def test_multi_unit_split_across_nodes_when_needed():
    demand = {"A": 5}
    cands = [
        _node("W1", 10.0, {"A": 3}),
        _node("W2", 20.0, {"A": 2}),
        _node("W3", 30.0, {"A": 1}),
    ]
    plan = solve_optimal_allocation(demand, cands)
    assert plan.feasible
    assert plan.shipments_count == 2
    assert sum(a.qty for a in plan.assignments) == 5
    assert {a.node_id for a in plan.assignments} == {"W1", "W2"}


def test_infeasible_returns_false():
    demand = {"A": 10}
    cands = [_node("W1", 5.0, {"A": 4}), _node("W2", 8.0, {"A": 5})]
    plan = solve_optimal_allocation(demand, cands)
    assert not plan.feasible
    assert plan.search_status == "INFEASIBLE"


def test_search_budget_respected_and_deterministic():
    demand = {f"S{i}": 1 for i in range(10)}
    cands = []
    for j in range(30):
        avail = {f"S{(j + k) % 10}": 1 for k in range(3)}
        cands.append(_node(f"N{j:02d}", float(j + 1), avail))

    p1 = solve_optimal_allocation(demand, cands, max_nodes_visited=100, time_budget_ms=10.0)
    p2 = solve_optimal_allocation(demand, cands, max_nodes_visited=100, time_budget_ms=10.0)
    assert p1.feasible
    assert p1.nodes_explored <= 100
    assert [(a.sku_id, a.node_id, a.qty) for a in p1.assignments] == [
        (a.sku_id, a.node_id, a.qty) for a in p2.assignments
    ]


def test_wall_clock_time_budget_triggers_bounded_best():
    # Demand=2 per SKU across partial 1-unit nodes prevents single-node pruning so >64 nodes are visited.
    demand = {f"S{i}": 2 for i in range(10)}
    cands = []
    for j in range(25):
        avail = {f"S{(j + offset) % 10}": 1 for offset in (0, 1, 3)}
        cands.append(_node(f"N{j:02d}", float(j + 1), avail))

    plan = solve_optimal_allocation(demand, cands, max_nodes_visited=500000, time_budget_ms=0.0)
    assert plan.feasible
    assert plan.search_status == "BOUNDED_BEST"
    covered: dict[str, int] = {}
    for a in plan.assignments:
        covered[a.sku_id] = covered.get(a.sku_id, 0) + a.qty
    assert covered == demand


def test_normalize_demand_and_haversine():
    d = normalize_demand([("B", 2), ("A", 1), ("B", 3)])
    assert d == {"A": 1, "B": 5}
    assert haversine_km(12.9716, 77.5946, 12.9716, 77.5946) == 0.0
    assert 5.0 < haversine_km(0.0, 0.0, 10.0 / 111.1949, 0.0) < 10.1


def test_dominance_pruning_does_not_prune_needed_split_pair():
    """
    Regression test for dominance-pruning bug:
    demand = {A: 2, B: 2}.
    N4 (3km)={A:1}, N5 (4km)={B:1}, N0 (5km)={A:1, B:1}, N1 (6km)={A:1, B:1}.
    Optimal is {N0, N1} = 2 shipments (11 km). Previously N0 pruned N1, forcing 3 shipments.
    """
    demand = {"A": 2, "B": 2}
    cands = [
        _node("N4", 3.0, {"A": 1}),
        _node("N5", 4.0, {"B": 1}),
        _node("N0", 5.0, {"A": 1, "B": 1}),
        _node("N1", 6.0, {"A": 1, "B": 1}),
    ]
    plan = solve_optimal_allocation(demand, cands)
    assert plan.feasible
    assert plan.shipments_count == 2
    assert plan.total_distance_km == 11.0
    assert {a.node_id for a in plan.assignments} == {"N0", "N1"}


def test_exhaustive_brute_force_equivalence_on_random_instances():
    """
    Prove exact optimality of solve_optimal_allocation against exhaustive 2^N brute force
    across 600 randomized multi-SKU, multi-unit, heterogeneous-distance instances.
    """
    import itertools
    import random

    rng = random.Random(202612)
    skus = ["A", "B", "C", "D", "E"]

    for _ in range(600):
        n_skus = rng.randint(2, 5)
        chosen_skus = skus[:n_skus]
        demand = {s: rng.randint(1, 3) for s in chosen_skus}
        n_nodes = rng.randint(3, 9)
        cands = []
        for j in range(n_nodes):
            avail = {s: rng.randint(0, 3) for s in chosen_skus if rng.random() < 0.7}
            cands.append(_node(f"N{j}", round(rng.uniform(1.0, 80.0), 2), avail))

        # Exhaustive brute-force minimum (shipments_count, round(sum_distance, 4))
        bf_best: tuple[int, float] | None = None
        for r in range(1, n_nodes + 1):
            if bf_best is not None and r > bf_best[0]:
                break
            for subset in itertools.combinations(cands, r):
                if all(
                    sum(c.available_by_sku.get(s, 0) for c in subset) >= q
                    for s, q in demand.items()
                ):
                    score = (r, round(sum(c.distance_km for c in subset), 4))
                    if bf_best is None or score < bf_best:
                        bf_best = score

        plan = solve_optimal_allocation(demand, cands, max_nodes_visited=50000, time_budget_ms=500.0)
        if bf_best is None:
            assert not plan.feasible
        else:
            assert plan.feasible
            assert (plan.shipments_count, round(plan.total_distance_km, 4)) == bf_best
            # Verify assigned quantities satisfy exact demand without exceeding node availability
            by_sku: dict[str, int] = {}
            cand_map = {c.node_id: c for c in cands}
            for a in plan.assignments:
                assert 1 <= a.qty <= cand_map[a.node_id].available_by_sku.get(a.sku_id, 0)
                by_sku[a.sku_id] = by_sku.get(a.sku_id, 0) + a.qty
            assert by_sku == demand
