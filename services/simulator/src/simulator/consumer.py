from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from json import JSONDecodeError
from typing import Optional

from confluent_kafka import Consumer

from .config import settings
from .models import Order, Trade

log = logging.getLogger("simulator")


class KafkaIn:
    def __init__(self) -> None:
        common = {
            "bootstrap.servers": settings.kafka_bootstrap,
            "group.id": (settings.kafka_group_id or f"{settings.kafka_client_id}-g"),
            "auto.offset.reset": "latest",
            "enable.auto.commit": True,
        }
        self.c_orders = Consumer(common | {"client.id": f"{settings.kafka_client_id}-orders"})
        self.c_trades = Consumer(common | {"client.id": f"{settings.kafka_client_id}-trades"})

        self.c_orders.subscribe([settings.topic_orders])
        self.c_trades.subscribe([settings.topic_trades])

    # ---------- Orders ----------

    def poll_order(self, timeout: float = 0.1) -> Optional[Order]:
        msg = self.c_orders.poll(timeout)
        if not msg or msg.error():
            return None

        val = msg.value()
        if val is None:
            return None

        # Parse JSON robustly; skip bad inputs instead of crashing
        try:
            d = json.loads(val)
        except JSONDecodeError:
            # Common dev gotcha: rpk produced pretty JSON, causing one-line-per-message.
            # Try first line only; if still bad, skip.
            try:
                first_line = val.decode(errors="ignore").splitlines()[0]
                d = json.loads(first_line)
                log.warning("orders.in had extra data; parsed first line only")
            except Exception:
                k = (msg.key() or b"no-key").decode(errors="ignore")
                sample = val[:200].decode(errors="ignore")
                log.warning("Skipping non-JSON message on %s (key=%s): %r",
                            settings.topic_orders, k, sample)
                return None
        except Exception as e:
            k = (msg.key() or b"no-key").decode(errors="ignore")
            sample = val[:200].decode(errors="ignore")
            log.warning("Skipping unparsable order on %s (key=%s): %s | sample=%r",
                        settings.topic_orders, k, e, sample)
            return None

        # Required fields (minimal)
        try:
            ts_client_raw = d["ts_client"]
            cl_ord_id = d["cl_ord_id"]
            user_id = d["user_id"]
            symbol = d["symbol"]
            side = d["side"]
            otype = d["type"]
            qty = int(d["qty"])
        except KeyError as k:
            log.warning("Order missing field %s, skipping: %r", k, d)
            return None

        # Normalize timestamp
        if isinstance(ts_client_raw, (int, float)):
            ts_client = _epoch_to_dt(ts_client_raw)
        else:
            ts_client = datetime.fromisoformat(str(ts_client_raw).replace("Z", "+00:00"))

        return Order(
            ts_client=ts_client,
            cl_ord_id=str(cl_ord_id),
            user_id=str(user_id),
            symbol=str(symbol),
            side=str(side),
            type=str(otype),
            qty=qty,
            limit_price=d.get("limit_price"),
            time_in_force=d.get("time_in_force", "DAY"),
            strategy_tag=d.get("strategy_tag"),
        )

    # ---------- Trades ----------

    def poll_trade(self, timeout: float = 0.0) -> Optional[Trade]:
        msg = self.c_trades.poll(timeout)
        if not msg or msg.error():
            return None

        val = msg.value()
        if val is None:
            return None

        # Parse JSON robustly; skip bad inputs instead of crashing
        try:
            d = json.loads(val)
        except Exception:
            k = (msg.key() or b"no-key").decode(errors="ignore")
            sample = val[:200].decode(errors="ignore")
            log.warning("Skipping non-JSON on %s (key=%s): %r",
                        settings.topic_trades, k, sample)
            return None

        # Accept multiple canonicalizations from the ingestor:
        # - timestamp: "ts_event" (older sim doc), "ts" (ingestor design), "timestamp", or epoch
        ts_raw = d.get("ts_event") or d.get("ts") or d.get("timestamp")
        if ts_raw is None:
            log.warning("Trade missing ts field, skipping: %r", d)
            return None
        ts_event = _parse_ts(ts_raw)

        # symbol aliases
        symbol = d.get("symbol") or d.get("sym") or d.get("S")
        if not symbol:
            log.warning("Trade missing symbol, skipping: %r", d)
            return None

        # price/size aliases
        price = d.get("price")
        if price is None:
            price = d.get("p")
        size = d.get("size")
        if size is None:
            size = d.get("s")

        if price is None or size is None:
            log.warning("Trade missing price/size, skipping: %r", d)
            return None

        return Trade(
            ts_event=ts_event,
            symbol=str(symbol),
            price=float(price),
            size=int(size),
        )

    # ---------- Lifecycle ----------

    def close(self) -> None:
        try:
            self.c_orders.close()
        finally:
            self.c_trades.close()


# ---------- Helpers ----------

def _parse_ts(ts_raw) -> datetime:
    """Handle RFC3339 strings and epoch seconds/ms/ns."""
    if isinstance(ts_raw, (int, float)):
        return _epoch_to_dt(ts_raw)
    return datetime.fromisoformat(str(ts_raw).replace("Z", "+00:00"))


def _epoch_to_dt(val: float | int) -> datetime:
    """Infer epoch unit by magnitude and convert to UTC datetime."""
    v = float(val)
    if v > 1e18:      # nanoseconds
        return datetime.fromtimestamp(v / 1e9, tz=timezone.utc)
    if v > 1e12:      # milliseconds
        return datetime.fromtimestamp(v / 1e3, tz=timezone.utc)
    return datetime.fromtimestamp(v, tz=timezone.utc)  # seconds
