"""Standalone mock payment gateway simulating declines, timeouts, and reconciliation."""

from __future__ import annotations

import asyncio
import os
import random
import time
from typing import Any, Literal
from uuid import uuid4

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel

DECLINE_RATE = float(os.getenv("PAYMENT_DECLINE_RATE", "0.15"))
TIMEOUT_RATE = float(os.getenv("PAYMENT_TIMEOUT_RATE", "0.05"))
TIMEOUT_SLEEP_SECONDS = float(os.getenv("PAYMENT_TIMEOUT_SLEEP_SECONDS", "2.6"))
RECONCILE_SETTLE_SECONDS = float(os.getenv("PAYMENT_SETTLE_SECONDS", "1.5"))

app = FastAPI(title="Mock Payment Gateway", version="1.0.0")


class ChargeRequest(BaseModel):
    payment_key: str
    order_id: str
    amount_cents: int
    card_token: str = "default"


# In-memory idempotent payment ledger keyed by payment_key
_ledger: dict[str, dict[str, Any]] = {}
_lock = asyncio.Lock()
_faults: dict[str, Any] = {"force_query_status": None}


class FaultConfig(BaseModel):
    force_query_status: int | None = None


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/faults")
async def set_faults(cfg: FaultConfig) -> dict[str, Any]:
    async with _lock:
        _faults["force_query_status"] = cfg.force_query_status
    return {"status": "updated", "force_query_status": cfg.force_query_status}


@app.post("/reset")
async def reset() -> dict[str, str]:
    async with _lock:
        _ledger.clear()
        _faults["force_query_status"] = None
    return {"status": "reset"}


@app.get("/stats")
async def stats() -> dict[str, Any]:
    now = time.monotonic()
    counts = {"CHARGED": 0, "DECLINED": 0, "NOT_CHARGED": 0, "PENDING": 0}
    charged_keys: list[str] = []
    async with _lock:
        for pk, rec in _ledger.items():
            eff = _effective_status(rec, now)
            counts[eff] = counts.get(eff, 0) + 1
            if eff == "CHARGED":
                charged_keys.append(pk)
    return {
        "total_attempts": len(_ledger),
        "counts": counts,
        "charged_payment_keys": charged_keys,
    }


def _effective_status(rec: dict[str, Any], now: float) -> str:
    if rec["state"] != "PENDING":
        return rec["state"]
    if now >= rec["settle_at"]:
        rec["state"] = rec["final_state"]
        return rec["state"]
    return "PENDING"


@app.post("/charges")
async def create_charge(req: ChargeRequest) -> JSONResponse:
    now = time.monotonic()
    async with _lock:
        existing = _ledger.get(req.payment_key)
        if existing is not None:
            eff = _effective_status(existing, now)
            if eff == "CHARGED":
                return JSONResponse(
                    status_code=200,
                    content={"status": "CHARGED", "tx_id": existing["tx_id"], "payment_key": req.payment_key},
                )
            if eff == "DECLINED":
                return JSONResponse(
                    status_code=402,
                    content={"status": "DECLINED", "reason": existing["reason"], "payment_key": req.payment_key},
                )
            if eff == "NOT_CHARGED":
                return JSONResponse(
                    status_code=402,
                    content={
                        "status": "DECLINED",
                        "reason": existing["reason"] or "NOT_CHARGED",
                        "payment_key": req.payment_key,
                    },
                )
            # eff == "PENDING": never overwrite or generate a second charge attempt
            return JSONResponse(
                status_code=504,
                content={"status": "UNKNOWN", "payment_key": req.payment_key},
            )

        token = req.card_token
        delay = 0.003
        simulate_timeout = False

        if token == "always_succeed":
            rec = {
                "state": "CHARGED",
                "tx_id": f"tx_{uuid4().hex[:12]}",
                "reason": None,
                "settle_at": now,
            }
        elif token == "always_decline":
            rec = {
                "state": "DECLINED",
                "tx_id": None,
                "reason": "CARD_DECLINED",
                "settle_at": now,
            }
        elif token == "slow_succeed_800ms":
            delay = 0.8
            rec = {
                "state": "CHARGED",
                "tx_id": f"tx_{uuid4().hex[:12]}",
                "reason": None,
                "settle_at": now,
            }
        elif token == "timeout_then_charged":
            simulate_timeout = True
            rec = {
                "state": "PENDING",
                "final_state": "CHARGED",
                "tx_id": f"tx_{uuid4().hex[:12]}",
                "reason": None,
                "settle_at": now + RECONCILE_SETTLE_SECONDS,
            }
        elif token == "timeout_then_not_charged":
            simulate_timeout = True
            rec = {
                "state": "PENDING",
                "final_state": "NOT_CHARGED",
                "tx_id": None,
                "reason": "GATEWAY_TIMEOUT_NOT_CHARGED",
                "settle_at": now + RECONCILE_SETTLE_SECONDS,
            }
        else:
            # Standard configured flash-sale distribution: 15% decline, 5% timeout/unknown, 80% charged
            r = random.random()
            if r < DECLINE_RATE:
                rec = {
                    "state": "DECLINED",
                    "tx_id": None,
                    "reason": "INSUFFICIENT_FUNDS_OR_DECLINED",
                    "settle_at": now,
                }
            elif r < DECLINE_RATE + TIMEOUT_RATE:
                simulate_timeout = True
                settled: Literal["CHARGED", "NOT_CHARGED"] = (
                    "CHARGED" if random.random() < 0.5 else "NOT_CHARGED"
                )
                rec = {
                    "state": "PENDING",
                    "final_state": settled,
                    "tx_id": f"tx_{uuid4().hex[:12]}" if settled == "CHARGED" else None,
                    "reason": None if settled == "CHARGED" else "TIMEOUT_ROLLED_BACK_AT_ACQUIRER",
                    "settle_at": now + RECONCILE_SETTLE_SECONDS,
                }
            else:
                rec = {
                    "state": "CHARGED",
                    "tx_id": f"tx_{uuid4().hex[:12]}",
                    "reason": None,
                    "settle_at": now,
                }

        _ledger[req.payment_key] = rec

    if simulate_timeout:
        await asyncio.sleep(TIMEOUT_SLEEP_SECONDS)
        return JSONResponse(status_code=504, content={"status": "UNKNOWN", "payment_key": req.payment_key})

    await asyncio.sleep(delay)
    if rec["state"] == "CHARGED":
        return JSONResponse(
            status_code=200,
            content={"status": "CHARGED", "tx_id": rec["tx_id"], "payment_key": req.payment_key},
        )
    return JSONResponse(
        status_code=402,
        content={"status": "DECLINED", "reason": rec["reason"], "payment_key": req.payment_key},
    )


@app.get("/charges/{payment_key}")
async def get_charge(payment_key: str) -> JSONResponse:
    now = time.monotonic()
    async with _lock:
        if _faults["force_query_status"] is not None:
            return JSONResponse(
                status_code=int(_faults["force_query_status"]),
                content={"status": "FAULT_INJECTED", "payment_key": payment_key},
            )
        rec = _ledger.get(payment_key)
        if rec is None:
            raise HTTPException(status_code=404, detail={"status": "NOT_FOUND"})
        eff = _effective_status(rec, now)
        payload = {
            "payment_key": payment_key,
            "status": eff,
            "tx_id": rec.get("tx_id") if eff == "CHARGED" else None,
            "reason": rec.get("reason"),
        }
    return JSONResponse(status_code=200, content=payload)
