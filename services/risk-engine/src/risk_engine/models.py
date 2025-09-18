from __future__ import annotations
from pydantic import BaseModel, Field
from typing import Optional, Literal

Side = Literal["BUY", "SELL"]

class ValidateOrderRequest(BaseModel):
    # Minimal fields (stateless service expects caller to provide needed context)
    user_id: str
    symbol: str
    side: Side
    qty: int = Field(gt=0)
    # Context snapshot from caller:
    # current net position BEFORE this order (shares)
    current_position: int = 0
    # realized PnL for the current trading day (in account currency)
    daily_realized_pnl: float = 0.0
    # optional timestamp iso (UTC) for trading-window check; server will fallback to now
    ts_utc: Optional[str] = None

class RuleViolation(BaseModel):
    rule: str
    reason: str
    details: dict = {}

class ValidateOrderResponse(BaseModel):
    allowed: bool
    violations: list[RuleViolation] = []
