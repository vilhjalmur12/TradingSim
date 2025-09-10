from __future__ import annotations
from collections import defaultdict
from dataclasses import dataclass
from typing import Dict, Tuple


@dataclass
class Position:
    qty: int = 0
    avg_price: float = 0.0
    realized: float = 0.0


class PositionBook:
    def __init__(self) -> None:
        self._pos: Dict[Tuple[str, str], Position] = defaultdict(Position)


    def apply_fill(self, user_id: str, symbol: str, side: str, qty: int, price: float) -> Position:
        key = (user_id, symbol)
        p = self._pos[key]
        if side == "BUY":
            new_qty = p.qty + qty
            p.avg_price = (p.avg_price * p.qty + price * qty) / max(new_qty, 1)
            p.qty = new_qty
        else: # SELL
            sell_qty = min(qty, p.qty)
            p.realized += (price - p.avg_price) * sell_qty
            p.qty -= sell_qty
            if p.qty == 0:
                p.avg_price = 0.0
        self._pos[key] = p
        return p


    def get(self, user_id: str, symbol: str) -> Position:
        return self._pos[(user_id, symbol)]