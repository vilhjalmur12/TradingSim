from __future__ import annotations
from dataclasses import asdict
from datetime import datetime, timezone
from typing import Dict, Optional
from .models import Order, Trade, ExecReport
from .state import PositionBook
from .pricing import SlippageModel, PartialFillModel
from .config import settings


class Matcher:
    def __init__(self, positions: PositionBook, slippage: SlippageModel, partials: PartialFillModel) -> None:
        self.positions = positions
        self.slippage = slippage
        self.partials = partials
        self.last_trade: Dict[str, Trade] = {}
        self.exec_counter = 0


    def on_trade(self, t: Trade) -> None:
        self.last_trade[t.symbol] = t


    def try_fill(self, o: Order) -> Optional[ExecReport]:
        last = self.last_trade.get(o.symbol)
        if not last:
            return None # no market ref yet


        # Determine if order is marketable
        mkt_price = last.price
        taker_price = self.slippage.apply(mkt_price, o.side)


        def marketable() -> bool:
            if o.type == "MARKET":
                return True
            if o.type == "LIMIT" and o.limit_price is not None:
                return taker_price <= o.limit_price if o.side == "BUY" else taker_price >= o.limit_price
            return False


        if not marketable():
            return None

        # inside try_fill() before using sample_fill
        sampler = getattr(self.partials, "sample_fill", None)
        if callable(sampler):
            fill_qty = sampler(o.qty, last.size)
        else:
            fill_qty = o.qty  # fallback: no partial fill method available

        # Partial fill logic based on last trade size
        fill_qty = self.partials.sample_fill(o.qty, last.size)


        # Update positions and build exec report
        pos = self.positions.apply_fill(o.user_id, o.symbol, o.side, fill_qty, taker_price)
        self.exec_counter += 1
        exec_id = f"e-{self.exec_counter:06d}"
        status = "FILLED" if fill_qty == o.qty else "PARTIAL_FILL"
        report = ExecReport(
            ts_exec=datetime.now(timezone.utc),
            cl_ord_id=o.cl_ord_id,
            exec_id=exec_id,
            fill_qty=fill_qty,
            fill_price=round(taker_price, 4),
            liquidity="TAKER",
            cum_qty=fill_qty,
            leaves_qty=max(0, o.qty - fill_qty),
            status=status,
            slippage_bps=settings.slippage_bps,
        )
        return report