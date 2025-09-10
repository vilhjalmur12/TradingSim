from __future__ import annotations
from dataclasses import dataclass
from typing import Optional
from datetime import datetime


@dataclass
class Trade:
    ts_event: datetime
    symbol: str
    price: float
    size: int


@dataclass
class Order:
    ts_client: datetime
    cl_ord_id: str
    user_id: str
    symbol: str
    side: str # BUY/SELL
    type: str # MARKET/LIMIT
    qty: int
    limit_price: Optional[float] = None
    time_in_force: str = "DAY"
    strategy_tag: Optional[str] = None


@dataclass
class ExecReport:
    ts_exec: datetime
    cl_ord_id: str
    exec_id: str
    fill_qty: int
    fill_price: float
    liquidity: str # MAKER/TAKER
    cum_qty: int
    leaves_qty: int
    status: str # NEW/PARTIAL_FILL/FILLED/REJECTED/CANCELLED
    slippage_bps: float