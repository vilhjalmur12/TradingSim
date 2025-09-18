from __future__ import annotations
import os
from pydantic import BaseModel

class Settings(BaseModel):
    port: int = int(os.getenv("PORT", "8091"))
    log_level: str = os.getenv("LOG_LEVEL", "INFO")
    app_version: str = os.getenv("APP_VERSION", "dev")

    # Kafka
    kafka_bootstrap: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092")
    kafka_client_id: str = os.getenv("KAFKA_CLIENT_ID", "risk")
    topic_risk_events: str = os.getenv("TOPIC_RISK_EVENTS", "risk.events")
    enable_kafka: bool = os.getenv("ENABLE_KAFKA", "true").lower() == "true"

    # Rules
    daily_loss_limit: float = float(os.getenv("DAILY_LOSS_LIMIT", "-2000"))
    max_pos_per_symbol: int = int(os.getenv("MAX_POS_PER_SYMBOL", "1000"))
    trading_window_utc: str | None = os.getenv("TRADING_WINDOW_UTC") or None  # "HH:MM-HH:MM"

settings = Settings()
