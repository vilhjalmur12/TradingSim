from __future__ import annotations
import json
import logging
from datetime import datetime, timezone
from confluent_kafka import Producer
from .config import settings
from .models import ValidateOrderRequest, ValidateOrderResponse

log = logging.getLogger("risk")

class RiskKafka:
    def __init__(self) -> None:
        if not settings.enable_kafka:
            self.producer = None
            return
        self.producer = Producer({
            "bootstrap.servers": settings.kafka_bootstrap,
            "client.id": settings.kafka_client_id,
            "enable.idempotence": True,
            "compression.type": "zstd",
            "linger.ms": 10,
            "acks": "all",
            "max.in.flight.requests.per.connection": 1,
        })

    def _emit(self, event: dict) -> None:
        if not self.producer:
            return
        self.producer.produce(
            topic=settings.topic_risk_events,
            key=event.get("user_id", "unknown").encode(),
            value=json.dumps(event).encode(),
            on_delivery=lambda err, msg: (
                log.error("risk.events delivery failed: %s", err) if err else None
            ),
        )
        self.producer.poll(0)

    def emit_validation(self, req: ValidateOrderRequest, resp: ValidateOrderResponse) -> None:
        event = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "type": "risk.validation",
            "user_id": req.user_id,
            "symbol": req.symbol,
            "side": req.side,
            "qty": req.qty,
            "allowed": resp.allowed,
            "violations": [v.model_dump() for v in resp.violations],
        }
        self._emit(event)

    def flush(self) -> None:
        if self.producer:
            self.producer.flush(5)
