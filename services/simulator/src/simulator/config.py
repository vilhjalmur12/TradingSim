from __future__ import annotations
import os
from pydantic import BaseModel


class Settings(BaseModel):
    kafka_bootstrap: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092")
    kafka_client_id: str = os.getenv("KAFKA_CLIENT_ID", "simulator")
    kafka_group_id: str | None = os.getenv("KAFKA_GROUP_ID")


    topic_orders: str = os.getenv("TOPIC_ORDERS", "orders.in")
    topic_trades: str = os.getenv("TOPIC_TRADES", "md.trades")
    topic_exec: str = os.getenv("TOPIC_EXEC", "exec.reports")
    topic_pos: str = os.getenv("TOPIC_POS", "positions")
    topic_pnl: str = os.getenv("TOPIC_PNL", "pnl.stream")


    log_level: str = os.getenv("LOG_LEVEL", "INFO")
    app_version: str = os.getenv("APP_VERSION", "dev")


    seed: int = int(os.getenv("SIMULATOR_SEED", "1337"))
    slippage_bps: float = float(os.getenv("SLIPPAGE_BPS", "2.5"))
    partial_prob: float = float(os.getenv("PARTIAL_PROB", "0.35"))
    fill_size_mult: float = float(os.getenv("FILL_SIZE_MULTIPLIER", "1.2"))


settings = Settings()