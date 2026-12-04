from datetime import datetime
from decimal import Decimal
from typing import List
from uuid import UUID
from pydantic import BaseModel, Field


class OrderLineCreate(BaseModel):
    line_number: int = Field(..., ge=1)
    sku: str = Field(..., min_length=1, max_length=64)
    ordered_qty: int = Field(..., gt=0)
    unit_price: Decimal = Field(..., ge=0, decimal_places=2)


class OrderCreateRequest(BaseModel):
    external_order_ref: str = Field(..., min_length=1, max_length=64)
    customer_id: str = Field(..., min_length=1, max_length=64)
    currency: str = Field(default="USD", min_length=3, max_length=3)
    lines: List[OrderLineCreate] = Field(..., min_length=1)


class OrderResponse(BaseModel):
    order_id: UUID
    external_order_ref: str
    idempotency_key: str
    customer_id: str
    status: str
    currency: str
    total_amount: Decimal
    created_at: datetime
    idempotent_replay: bool = False
