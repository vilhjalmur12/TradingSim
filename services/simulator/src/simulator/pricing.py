from __future__ import annotations
import random

class SlippageModel:
    def __init__(self, seed: int, bps: float) -> None:
        self.rng = random.Random(seed)
        self.bps = float(bps)

    def apply(self, price: float, side: str) -> float:
        # positive bps worsens price for taker
        sign = 1.0 if side.upper() == "BUY" else -1.0
        return float(price) * (1.0 + sign * (self.bps / 1e4))


class PartialFillModel:
    """
    Simple partial-fill sampler:
      - with probability base_prob, cap filled qty to last_trade_size * size_mult
      - otherwise fill full requested qty
    """
    def __init__(self, seed: int, base_prob: float, size_mult: float) -> None:
        self.rng = random.Random(int(seed) + 42)
        self.base_prob = max(0.0, min(1.0, float(base_prob)))
        self.size_mult = max(0.1, float(size_mult))

    # ✅ this is the method matcher.py expects
    def sample_fill(self, order_qty: int, last_trade_size: int) -> int:
        order_qty = int(order_qty)
        last_trade_size = max(1, int(last_trade_size))
        if self.rng.random() < self.base_prob:
            max_fill = max(1, int(last_trade_size * self.size_mult))
            return min(order_qty, max_fill)
        return order_qty

    # Backward-compat alias if a different name was used somewhere
    def next_fill(self, order_qty: int, last_trade_size: int) -> int:
        return self.sample_fill(order_qty, last_trade_size)
