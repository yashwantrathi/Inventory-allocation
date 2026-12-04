"""Async HTTP client for external payment provider (aiohttp C parser + explicit UNKNOWN)."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Literal, Optional

import aiohttp

from app.config import settings

_session: Optional[aiohttp.ClientSession] = None


@dataclass(frozen=True)
class PaymentChargeResult:
    state: Literal["CHARGED", "DECLINED", "UNKNOWN"]
    tx_id: Optional[str] = None
    error: Optional[str] = None


@dataclass(frozen=True)
class PaymentQueryResult:
    state: Literal["CHARGED", "DECLINED", "NOT_CHARGED", "NOT_FOUND", "PENDING", "UNREACHABLE"]
    tx_id: Optional[str] = None
    error: Optional[str] = None


async def init_payment_client() -> None:
    global _session
    if _session is None:
        connector = aiohttp.TCPConnector(limit=300, limit_per_host=300, ttl_dns_cache=60)
        timeout = aiohttp.ClientTimeout(total=settings.payment_timeout_seconds)
        _session = aiohttp.ClientSession(
            base_url=settings.payment_service_url,
            connector=connector,
            timeout=timeout,
        )


async def close_payment_client() -> None:
    global _session
    if _session is not None:
        await _session.close()
        _session = None


def _get_session() -> aiohttp.ClientSession:
    if _session is None:
        raise RuntimeError("Payment HTTP client not initialized")
    return _session


async def charge_payment(
    payment_key: str,
    order_id: str,
    amount_cents: int,
    card_token: str = "default",
) -> PaymentChargeResult:
    """Invoke payment gateway charge. Timeouts/5xx map explicitly to UNKNOWN."""
    session = _get_session()
    try:
        async with session.post(
            "/charges",
            json={
                "payment_key": payment_key,
                "order_id": order_id,
                "amount_cents": amount_cents,
                "card_token": card_token,
            },
        ) as resp:
            if resp.status in (200, 201):
                data = await resp.json()
                status = data.get("status")
                if status == "CHARGED":
                    return PaymentChargeResult(state="CHARGED", tx_id=data.get("tx_id"))
                if status == "DECLINED":
                    return PaymentChargeResult(
                        state="DECLINED", error=data.get("reason", "PAYMENT_DECLINED")
                    )
                return PaymentChargeResult(state="UNKNOWN", error=f"unexpected_status:{status}")

            if resp.status == 402:
                data = await resp.json()
                return PaymentChargeResult(
                    state="DECLINED", error=data.get("reason", "PAYMENT_DECLINED")
                )

            return PaymentChargeResult(state="UNKNOWN", error=f"gateway_http_{resp.status}")
    except (asyncio.TimeoutError, aiohttp.ClientError) as exc:
        return PaymentChargeResult(
            state="UNKNOWN", error=f"transport_or_timeout: {type(exc).__name__}"
        )


async def query_payment_status(payment_key: str) -> PaymentQueryResult:
    """Reconcile an ambiguous or interrupted payment attempt by payment_key."""
    session = _get_session()
    try:
        async with session.get(f"/charges/{payment_key}") as resp:
            if resp.status == 404:
                return PaymentQueryResult(state="NOT_FOUND", error="charge_never_reached_provider")

            if resp.status == 200:
                data = await resp.json()
                status = data.get("status")
                if status == "CHARGED":
                    return PaymentQueryResult(state="CHARGED", tx_id=data.get("tx_id"))
                if status in ("DECLINED", "NOT_CHARGED"):
                    return PaymentQueryResult(state=status, error=data.get("reason"))
                if status == "PENDING":
                    return PaymentQueryResult(state="PENDING")
                return PaymentQueryResult(state="UNREACHABLE", error=f"unknown_state:{status}")

            return PaymentQueryResult(state="UNREACHABLE", error=f"gateway_http_{resp.status}")
    except (asyncio.TimeoutError, aiohttp.ClientError) as exc:
        return PaymentQueryResult(state="UNREACHABLE", error=type(exc).__name__)
