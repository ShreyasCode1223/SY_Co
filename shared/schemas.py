"""Shared Pydantic request, response, and event schemas for SY Company."""

from datetime import datetime
from enum import Enum
from typing import Any, Optional
from uuid import UUID

from pydantic import BaseModel, ConfigDict, EmailStr, Field


class OrderStatus(str, Enum):
    PENDING_PAYMENT = "PENDING_PAYMENT"
    PAID = "PAID"
    PACKED = "PACKED"
    SHIPPED = "SHIPPED"
    DELIVERED = "DELIVERED"
    CANCELLED = "CANCELLED"


class WarehouseStatus(str, Enum):
    NOT_QUEUED = "NOT_QUEUED"
    QUEUED = "QUEUED"
    PACKED = "PACKED"
    SHIPPED = "SHIPPED"
    DELIVERED = "DELIVERED"


ALLOWED_WAREHOUSE_TRANSITIONS: dict[OrderStatus, OrderStatus] = {
    OrderStatus.PAID: OrderStatus.PACKED,
    OrderStatus.PACKED: OrderStatus.SHIPPED,
    OrderStatus.SHIPPED: OrderStatus.DELIVERED,
}


# ------------------------------------------------------------
# Catalog Schemas
# ------------------------------------------------------------
class ProductOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    sku: str
    name: str
    description: str
    category: str
    price_cents: int
    stock_quantity: int
    low_stock_threshold: int
    image_url: str
    is_active: bool
    created_at: datetime
    updated_at: datetime

    @property
    def is_low_stock(self) -> bool:
        return self.stock_quantity <= self.low_stock_threshold


class ProductSort(str, Enum):
    NEWEST = "newest"
    PRICE_ASC = "price_asc"
    PRICE_DESC = "price_desc"
    RELEVANCE = "relevance"


class ProductListResponse(BaseModel):
    items: list[ProductOut]
    total: int
    page: int = 1
    page_size: int = 12
    total_pages: int = 1
    cache_hit: bool = False


# ------------------------------------------------------------
# Order Schemas
# ------------------------------------------------------------
class OrderItemInput(BaseModel):
    sku: str = Field(..., min_length=1, max_length=64)
    quantity: int = Field(..., gt=0, le=100)


class CreateOrderRequest(BaseModel):
    customer_name: str = Field(..., min_length=2, max_length=150)
    customer_email: EmailStr
    shipping_address: str = Field(..., min_length=5, max_length=500)
    items: list[OrderItemInput] = Field(..., min_length=1, max_length=50)
    # Optional test override for educational demos / load tests:
    # "success", "fail", or None (uses server PAYMENT_SUCCESS_RATE)
    mock_payment_outcome: Optional[str] = Field(default=None, pattern="^(success|fail)$")


class OrderItemOut(BaseModel):
    sku: str
    product_name: str
    quantity: int
    unit_price_cents: int
    line_total_cents: int


class PaymentOut(BaseModel):
    id: UUID
    provider: str
    provider_ref: Optional[str] = None
    amount_cents: int
    status: str
    failure_reason: Optional[str] = None
    processed_at: datetime


class InvoiceSummary(BaseModel):
    invoice_number: str
    generated_at: datetime
    invoice_json: dict[str, Any]


class OrderResponse(BaseModel):
    id: UUID
    customer_name: str
    customer_email: str
    shipping_address: str
    status: OrderStatus
    warehouse_status: WarehouseStatus
    total_cents: int
    currency: str = "USD"
    tracking_number: Optional[str] = None
    failure_reason: Optional[str] = None
    trace_id: str
    items: list[OrderItemOut] = Field(default_factory=list)
    payment: Optional[PaymentOut] = None
    invoice: Optional[InvoiceSummary] = None
    created_at: datetime
    updated_at: datetime


# ------------------------------------------------------------
# Warehouse Schemas
# ------------------------------------------------------------
class UpdateOrderStatusRequest(BaseModel):
    status: OrderStatus
    tracking_number: Optional[str] = Field(default=None, max_length=64)


class RestockRequest(BaseModel):
    sku: str = Field(..., min_length=1, max_length=64)
    quantity: int = Field(..., gt=0, le=10000)


class RestockResponse(BaseModel):
    sku: str
    previous_stock: int
    added_quantity: int
    new_stock: int
    cache_invalidated: bool


class OutboxEventSummary(BaseModel):
    id: UUID
    aggregate_type: str
    aggregate_id: UUID
    event_type: str
    trace_id: str
    attempts: int
    last_error: Optional[str] = None
    created_at: datetime
    published_at: Optional[datetime] = None


class PipelineHealthResponse(BaseModel):
    outbox_pending: int
    outbox_published: int
    orders_stream_length: int
    dlq_stream_length: int
    fulfillment_group_lag: Optional[int] = None
    notification_group_lag: Optional[int] = None
    invoices_generated: int
    notifications_sent: int
    recent_outbox_events: list[OutboxEventSummary] = Field(default_factory=list)
    recent_dlq_messages: list[dict[str, Any]] = Field(default_factory=list)


# ------------------------------------------------------------
# Domain Event Schema (Outbox -> Redis Streams)
# ------------------------------------------------------------
class OrderEvent(BaseModel):
    event_id: str
    event_type: str
    aggregate_id: str
    trace_id: str
    occurred_at: str
    data: dict[str, Any]
