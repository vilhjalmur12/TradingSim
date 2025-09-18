from __future__ import annotations
from datetime import datetime, time, timezone
from dateutil import parser as dtparse
from .models import ValidateOrderRequest, RuleViolation, ValidateOrderResponse
from .config import settings

def _now_utc(ts_str: str | None) -> datetime:
    if ts_str:
        try:
            return dtparse.isoparse(ts_str).astimezone(timezone.utc)
        except Exception:
            pass
    return datetime.now(timezone.utc)

def _parse_window(window: str | None) -> tuple[time, time] | None:
    if not window:
        return None
    try:
        a, b = window.split("-")
        h1, m1 = map(int, a.split(":"))
        h2, m2 = map(int, b.split(":"))
        return (time(h1, m1), time(h2, m2))
    except Exception:
        return None

def rule_trading_window(req: ValidateOrderRequest) -> RuleViolation | None:
    wnd = _parse_window(settings.trading_window_utc)
    if not wnd:
        return None
    now = _now_utc(req.ts_utc).time()
    start, end = wnd
    ok = start <= now <= end if start <= end else (now >= start or now <= end)  # handle wrap
    if not ok:
        return RuleViolation(
            rule="TRADING_WINDOW",
            reason=f"Outside trading window (UTC {start.strftime('%H:%M')}-{end.strftime('%H:%M')})",
            details={"now_utc": _now_utc(req.ts_utc).isoformat()},
        )
    return None

def rule_daily_loss(req: ValidateOrderRequest) -> RuleViolation | None:
    if req.daily_realized_pnl <= settings.daily_loss_limit:
        return RuleViolation(
            rule="DAILY_LOSS_LIMIT",
            reason=f"Daily realized PnL {req.daily_realized_pnl:.2f} <= limit {settings.daily_loss_limit:.2f}",
            details={"limit": settings.daily_loss_limit},
        )
    return None

def rule_position_cap(req: ValidateOrderRequest) -> RuleViolation | None:
    # Proposed post-trade position
    sign = 1 if req.side == "BUY" else -1
    post = req.current_position + sign * req.qty
    if abs(post) > settings.max_pos_per_symbol:
        return RuleViolation(
            rule="MAX_POS_PER_SYMBOL",
            reason=f"Post position {post} exceeds cap {settings.max_pos_per_symbol}",
            details={"pre": req.current_position, "qty": req.qty, "cap": settings.max_pos_per_symbol},
        )
    return None

def validate(req: ValidateOrderRequest) -> ValidateOrderResponse:
    violations = []
    for check in (rule_trading_window, rule_daily_loss, rule_position_cap):
        v = check(req)
        if v:
            violations.append(v)
    return ValidateOrderResponse(allowed=(len(violations) == 0), violations=violations)
