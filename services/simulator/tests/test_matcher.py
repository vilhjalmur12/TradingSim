from datetime import datetime, timezone
from simulator.matcher import Matcher
from simulator.state import PositionBook
from simulator.pricing import SlippageModel, PartialFillModel
from simulator.models import Trade, Order




def make_matcher():
    return Matcher(PositionBook(), SlippageModel(1, 0.0), PartialFillModel(1, 0.0, 10.0))




def test_market_order_fills_on_trade():
    m = make_matcher()
    m.on_trade(Trade(datetime.now(timezone.utc), "AAPL", 100.0, 100))
    o = Order(datetime.now(timezone.utc), "c1", "u1", "AAPL", "BUY", "MARKET", 10)
    rep = m.try_fill(o)
    assert rep and rep.status == "FILLED" and rep.fill_qty == 10




def test_limit_order_respects_price():
    m = make_matcher()
    m.on_trade(Trade(datetime.now(timezone.utc), "AAPL", 100.0, 100))
    o = Order(datetime.now(timezone.utc), "c2", "u1", "AAPL", "BUY", "LIMIT", 10, limit_price=99.5)
    assert m.try_fill(o) is None # not marketable at 100