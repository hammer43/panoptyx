from __future__ import annotations
from pydantic import BaseModel, Field
from typing import Literal, List

class BaseEvent(BaseModel):
    event_id: str
    event_ts_ms: int  # epoch millis (ksqlDB event-time)
    event_time: str   # ISO string (debug)
    product_id: str
    region: str

class ClickEvent(BaseEvent):
    session_id: str
    user_id_hash: str
    price_seen: float
    channel: str = "web"

class OrderEvent(BaseEvent):
    order_id: str
    qty: int = 1
    unit_price: float
    currency: str = "CAD"

class InventoryEvent(BaseEvent):
    on_hand: int
    reserved: int = 0
    inbound_qty: int = 0
    inbound_eta_minutes: int = 0

class CompetitorPriceEvent(BaseEvent):
    competitor: str
    competitor_price: float
    currency: str = "CAD"

class PredictionEvent(BaseModel):
    product_id: str
    region: str
    feature_window_end_ts_ms: int
    event_ts_ms: int
    demand_q15m: float
    demand_q1h: float
    demand_q1d: float
    stockout_prob_24h: float
    confidence: float
    model_version: str

class ActionEvent(BaseModel):
    action_id: str
    product_id: str
    region: str
    feature_window_end_ts_ms: int
    event_ts_ms: int
    action: Literal["RAISE","LOWER","HOLD"]
    pct_change: float
    confidence: float
    reason_codes: List[str] = Field(default_factory=list)
    guardrails_applied: List[str] = Field(default_factory=list)
    policy_version: str = "pv1"
