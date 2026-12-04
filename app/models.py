"""Pydantic request and response schemas."""

from datetime import datetime
from typing import Any, Literal, Optional
from uuid import UUID

from pydantic import BaseModel, Field, model_validator


class CartItem(BaseModel):
    sku_id: str = Field(..., min_length=1, max_length=64)
    qty: int = Field(..., ge=1, le=10000)


class SeedNode(BaseModel):
    node_id: str = Field(..., min_length=1, max_length=64)
    node_type: Literal["WAREHOUSE", "STORE"]
    lat: float
    lon: float


class SeedStock(BaseModel):
    sku_id: str = Field(..., min_length=1, max_length=64)
    node_id: str = Field(..., min_length=1, max_length=64)
    on_hand: int = Field(..., ge=0)
    safety_stock: int = Field(0, ge=0)
    shard_count: int = Field(4, ge=1, le=64)


class SeedRequest(BaseModel):
    reset: bool = False
    nodes: list[SeedNode] = Field(default_factory=list)
    inventory: list[SeedStock] = Field(default_factory=list)


class ReserveRequest(BaseModel):
    items: list[CartItem] = Field(..., min_length=1)
    customer_lat: float = 0.0
    customer_lon: float = 0.0
    ttl_seconds: Optional[int] = Field(default=None, ge=1, le=3600)


class CheckoutRequest(BaseModel):
    reservation_id: Optional[UUID] = None
    items: Optional[list[CartItem]] = None
    customer_lat: float = 0.0
    customer_lon: float = 0.0
    amount_cents: int = Field(default=5000, ge=0)
    card_token: str = Field(default="default", min_length=1, max_length=128)
    ttl_seconds: Optional[int] = Field(default=None, ge=1, le=3600)

    @model_validator(mode="after")
    def validate_source(self) -> "CheckoutRequest":
        has_res = self.reservation_id is not None
        has_items = self.items is not None and len(self.items) > 0
        if has_res == has_items:
            raise ValueError("Specify exactly one of reservation_id or non-empty items (not both)")
        return self


class PlanRequest(BaseModel):
    items: list[CartItem] = Field(..., min_length=1)
    customer_lat: float = 0.0
    customer_lon: float = 0.0


class AllocationLineOut(BaseModel):
    sku_id: str
    node_id: str
    qty: int
    distance_km: float


class ReservationResponse(BaseModel):
    reservation_id: UUID
    status: str
    expires_at: datetime
    lines: list[AllocationLineOut]
    allocation_explanation: dict[str, Any]


class OrderResponse(BaseModel):
    order_id: UUID
    reservation_id: UUID
    status: str
    amount_cents: int
    payment_tx_id: Optional[str] = None
    payment_error: Optional[str] = None
    shipments_count: int = 0
    total_distance_km: float = 0.0
    allocations: list[AllocationLineOut] = Field(default_factory=list)
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None
