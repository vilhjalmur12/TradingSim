from simulator.pricing import SlippageModel, PartialFillModel


def test_slippage_direction():
    m = SlippageModel(seed=1, bps=10)
    assert m.apply(100.0, "BUY") > 100.0
    assert m.apply(100.0, "SELL") < 100.0


def test_partial_fill_bounds():
    p = PartialFillModel(seed=1, base_prob=1.0, size_mult=1.0)
    filled = p.sample_fill(order_qty=500, last_trade_size=200)
    assert filled <= 200 # bounded by size*mult when partial path taken