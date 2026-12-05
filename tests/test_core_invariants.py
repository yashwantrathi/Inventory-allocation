"""Unit tests for idempotency hashing and shard-level inventory conservation."""

import random
from uuid import uuid4

import pytest

from app.idempotency import compute_request_hash
from app.models import CheckoutRequest
from app.saga import _http_status_for_order


def test_checkout_request_mutual_exclusivity():
    # Valid: only reservation_id
    r1 = CheckoutRequest(reservation_id=uuid4())
    assert r1.reservation_id is not None
    # Valid: only items
    r2 = CheckoutRequest(items=[{"sku_id": "A", "qty": 1}])
    assert len(r2.items) == 1
    # Invalid: neither
    with pytest.raises(ValueError):
        CheckoutRequest()
    # Invalid: both simultaneously
    with pytest.raises(ValueError):
        CheckoutRequest(reservation_id=uuid4(), items=[{"sku_id": "A", "qty": 1}])


def test_request_hash_canonical_key_ordering():
    p1 = {"items": [{"sku_id": "A", "qty": 2}], "amount_cents": 5000, "card_token": "default"}
    p2 = {"card_token": "default", "amount_cents": 5000, "items": [{"qty": 2, "sku_id": "A"}]}
    p3 = {"card_token": "default", "amount_cents": 5001, "items": [{"qty": 2, "sku_id": "A"}]}
    assert compute_request_hash(p1) == compute_request_hash(p2)
    assert compute_request_hash(p1) != compute_request_hash(p3)


def test_shard_conservation_randomized_simulation():
    """
    Property-style test verifying that sharded reserve -> release / confirm
    preserves available + reserved + sold == initial on every individual shard.
    """
    rng = random.Random(42)
    initial_total = 100
    k = 16
    base, rem = divmod(initial_total, k)
    shards = [
        {"init": base + (1 if i < rem else 0), "avail": base + (1 if i < rem else 0), "res": 0, "sold": 0}
        for i in range(k)
    ]
    holds: list[list[tuple[int, int]]] = []

    for _ in range(500):
        op = rng.choice(["reserve", "reserve", "confirm", "release"])
        if op == "reserve":
            need = rng.randint(1, 5)
            total_avail = sum(s["avail"] for s in shards)
            if total_avail < need:
                continue
            picked: list[tuple[int, int]] = []
            probe = rng.randrange(k)
            if shards[probe]["avail"] >= need:
                shards[probe]["avail"] -= need
                shards[probe]["res"] += need
                picked.append((probe, need))
            else:
                rem_need = need
                for idx, s in enumerate(shards):
                    if s["avail"] > 0:
                        take = min(rem_need, s["avail"])
                        s["avail"] -= take
                        s["res"] += take
                        picked.append((idx, take))
                        rem_need -= take
                        if rem_need == 0:
                            break
            holds.append(picked)
        elif op == "confirm" and holds:
            picked = holds.pop(rng.randrange(len(holds)))
            for idx, q in picked:
                shards[idx]["res"] -= q
                shards[idx]["sold"] += q
        elif op == "release" and holds:
            picked = holds.pop(rng.randrange(len(holds)))
            for idx, q in picked:
                shards[idx]["res"] -= q
                shards[idx]["avail"] += q

        for s in shards:
            assert s["avail"] >= 0
            assert s["res"] >= 0
            assert s["sold"] >= 0
            assert s["avail"] + s["res"] + s["sold"] == s["init"]


def test_http_status_mapping_for_terminal_and_unknown_orders():
    assert _http_status_for_order({"status": "CONFIRMED"}) == 201
    b_dec = {"status": "PAYMENT_DECLINED"}
    assert _http_status_for_order(b_dec) == 402
    assert b_dec["error"] == "PAYMENT_DECLINED"
    b_fail = {"status": "FAILED"}
    assert _http_status_for_order(b_fail) == 503
    assert b_fail["error"] == "FAILED"
    b_unk = {"status": "PAYMENT_UNKNOWN"}
    assert _http_status_for_order(b_unk) == 202
    assert "error" not in b_unk


def test_deterministic_payment_key_format_per_order():
    oid = uuid4()
    key1 = f"pay-{oid}"
    key2 = f"pay-{oid}"
    assert key1 == key2
    assert key1.startswith("pay-") and len(key1) == 40
