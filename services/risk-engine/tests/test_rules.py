from risk_engine.models import ValidateOrderRequest
from risk_engine.rules import validate

def test_allows_when_within_limits():
    req = ValidateOrderRequest(
        user_id="u1", symbol="AAPL", side="BUY", qty=10,
        current_position=0, daily_realized_pnl=100.0
    )
    resp = validate(req)
    assert resp.allowed

def test_blocks_daily_loss():
    req = ValidateOrderRequest(
        user_id="u1", symbol="AAPL", side="BUY", qty=1,
        current_position=0, daily_realized_pnl=-99999.0
    )
    resp = validate(req)
    assert not resp.allowed
    assert any(v.rule == "DAILY_LOSS_LIMIT" for v in resp.violations)

def test_blocks_position_cap():
    req = ValidateOrderRequest(
        user_id="u1", symbol="AAPL", side="BUY", qty=2000,
        current_position=50, daily_realized_pnl=0.0
    )
    resp = validate(req)
    assert not resp.allowed
    assert any(v.rule == "MAX_POS_PER_SYMBOL" for v in resp.violations)
