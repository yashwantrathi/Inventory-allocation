"""Async HTTP client for external payment provider with explicit UNKNOWN semantics."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal, Optional

import httpx

from app.config import settings

_client: Optional[httpx.AsyncClient] = None


@dataclass(frozen=True)
class PaymentChargeResult:
    state: Literal["CHARGED", "DECLINED", "UNKNOWN"]
    tx_id: Optional[str] = None
    error: Optional[str] = None


@dataclass(frozen=True)
class PaymentQueryResult:
    state: Literal["CHARGED", "DECLINED", "NOT_CHARGED", "PENDING", "UNREACHABLE"]
    tx_id: Optional[str] = None
    error: Optional[str] = None


async def init_payment_client() -> None:
    global _client
    if _client is None:
        _client = httpx.AsyncClient(
            base_url=settings.payment_service_url,
            timeout=httpx.Timeout(settings.payment_timeout_seconds),
            limits=httpx.Limits(max_connections=250, max_keepalive_connections=60),
        )


async def close_payment_client() -> None:
    global _client
    if _client is not None:
        await _client.aclose()
        _client = None


def _get_client() -> httpx.AsyncClient:
    if _client is None:
        raise RuntimeError("Payment HTTP client not initialized")
    return _client


async def charge_payment(
    payment_key: str,
    order_id: str,
    amount_cents: int,
    card_token: str = "default",
) -> PaymentChargeResult:
    """Invoke payment gateway charge. Timeouts/5xx map explicitly to UNKNOWN."""
    client = _get_client()
    try:
        resp = await client.post(
            "/charges",
            json={
                "payment_key": payment_key,
                "order_id": order_id,
                "amount_cents": amount_cents,
                "card_token": card_token,
            },
        )
    except (httpx.TimeoutException, httpx.TransportError) as exc:
        return PaymentChargeResult(state="UNKNOWN", error=f"transport_or_timeout: {type(exc).__name__}")

    if resp.status_code in (200, 201):
        data = resp.json()
        status = data.get("status")
        if status == "CHARGED":
            return PaymentChargeResult(state="CHARGED", tx_id=data.get("tx_id"))
        if status == "DECLINED":
            return PaymentChargeResult(state="DECLINED", error=data.get("reason", "PAYMENT_DECLINED"))
        return PaymentChargeResult(state="UNKNOWN", error=f"unexpected_status:{status}")

    if resp.status_code == 402:
        data = resp.json()
        return PaymentChargeResult(state="DECLINED", error=data.get("reason", "PAYMENT_DECLINED"))

    return PaymentChargeResult(state="UNKNOWN", error=f"gateway_http_{resp.status_code}")


async def query_payment_status(payment_key: str) -> PaymentQueryResult:
    """Reconcile an ambiguous or interrupted payment attempt by payment_key."""
    client = _get_client()
    try:
        resp = await client.get(f"/charges/{payment_key}")
    except (httpx.TimeoutException, httpx.TransportError) as exc:
        return PaymentQueryResult(state="UNREACHABLE", error=type(exc).__name__)

    if resp.status_code == 404:
        return PaymentQueryResult(state="NOT_CHARGED", error="charge_never_reached_provider")

    if resp.status_code == 200:
        data = resp.json()
        status = data.get("status")
        if status == "CHARGED":
            return PaymentQueryResult(state="CHARGED", tx_id=data.get("tx_id"))
        if status in ("DECLINED", "NOT_CHARGED"):
            return PaymentQueryResult(state=status, error=data.get("reason"))
        if status == "PENDING":
            return PaymentQueryResult(state="PENDING")
        return PaymentQueryResult(state="UNREACHABLE", error=f"unknown_state:{status}")

    return PaymentQueryResult(state="UNREACHABLE", error=f"gateway_http_{resp.status_code}")
