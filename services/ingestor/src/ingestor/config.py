# services/ingestor/src/ingestor/config.py
from __future__ import annotations
from pydantic import BaseModel, Field
from typing import List
import os, yaml


class KafkaCfg(BaseModel):
    bootstrap_servers: str = Field(default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092"))
    client_id: str = Field(default=os.getenv("KAFKA_CLIENT_ID", "ingestor"))
    compression: str = Field(default=os.getenv("KAFKA_COMPRESSION", "zstd"))
    acks: str = Field(default=os.getenv("KAFKA_ACKS", "all"))
    linger_ms: int = Field(default=int(os.getenv("KAFKA_LINGER_MS", 20)))
    batch_size: int = Field(default=int(os.getenv("KAFKA_BATCH_SIZE", 131072)))
    max_in_flight: int = Field(default=int(os.getenv("KAFKA_MAX_IN_FLIGHT", 1)))


class AppCfg(BaseModel):
    log_level: str = Field(default=os.getenv("LOG_LEVEL", "INFO"))
    metrics_port: int = Field(default=int(os.getenv("METRICS_PORT", 9108)))
    health_port: int = Field(default=int(os.getenv("HEALTHCHECK_PORT", 8088)))
    shutdown_timeout_s: int = Field(default=int(os.getenv("SHUTDOWN_TIMEOUT_S", 15)))
    reconnect_base_s: int = Field(default=int(os.getenv("RECONNECT_BASE_S", 1)))
    reconnect_max_s: int = Field(default=int(os.getenv("RECONNECT_MAX_S", 30)))


class AlpacaCfg(BaseModel):
    api_key: str = Field(default=os.getenv("ALPACA_API_KEY", ""))
    api_secret: str = Field(default=os.getenv("ALPACA_API_SECRET", ""))
    data_feed: str = Field(default=os.getenv("ALPACA_DATA_FEED", "iex"))
    ws_url: str = Field(default=os.getenv("ALPACA_WS_URL", "wss://stream.data.alpaca.markets/v2/{feed}"))
    subscribe: List[str] = Field(default=os.getenv("ALPACA_SUBSCRIBE", "trades,quotes,bars").split(","))
    symbols_csv: str = Field(default=os.getenv("SYMBOLS_CSV", ""))


class Topics(BaseModel):
    # Allow env overrides while keeping sane defaults
    trades: str = Field(default=os.getenv("TOPIC_TRADES", "md.trades"))
    quotes: str = Field(default=os.getenv("TOPIC_QUOTES", "md.quotes"))
    bars: str = Field(default=os.getenv("TOPIC_BARS", "md.bars-1s"))


class Cfg(BaseModel):
    alpaca: AlpacaCfg = AlpacaCfg()
    kafka: KafkaCfg = KafkaCfg()
    app: AppCfg = AppCfg()
    topics: Topics = Topics()
    symbols: List[str] = []

    @classmethod
    def load(cls) -> "Cfg":
        cfg = cls()
        path = os.getenv("SYMBOLS_YAML", "/app/config/symbols.yaml")
        csv = cfg.alpaca.symbols_csv
        if csv:
            cfg.symbols = [s.strip().upper() for s in csv.split(",") if s.strip()]
        else:
            try:
                with open(path, "r") as f:
                    y = yaml.safe_load(f) or {}
                    raw = y.get("symbols") or y.get("equities") or []
                    cfg.symbols = [str(s).strip().upper() for s in raw if str(s).strip()]
            except FileNotFoundError:
                cfg.symbols = []
        return cfg