from __future__ import annotations
import json
import logging
from confluent_kafka import Producer
from .config import settings

log = logging.getLogger("simulator")

class KafkaOut:
    def __init__(self) -> None:
        self.producer = Producer({
            "bootstrap.servers": settings.kafka_bootstrap,
            "client.id": settings.kafka_client_id,
            "enable.idempotence": True,
            "compression.type": "zstd",
            "linger.ms": 10,
            "batch.num.messages": 1000,
            "acks": "all",
            "max.in.flight.requests.per.connection": 1,
        })

    def _dr(self, err, msg) -> None:
        if err is not None:
            log.error("Kafka delivery failed: topic=%s key=%s err=%s",
                      msg.topic(), msg.key(), err.str())
        else:
            # keep it debug to avoid chatty logs; flip to info if you want
            log.debug("Kafka delivered: topic=%s partition=%s offset=%s key=%s",
                      msg.topic(), msg.partition(), msg.offset(), msg.key())

    def _send(self, topic: str, key: str, value: dict) -> None:
        self.producer.produce(
            topic=topic,
            key=key.encode(),
            value=json.dumps(value).encode(),
            on_delivery=self._dr,
        )
        # serve delivery callbacks and pump the queue
        self.producer.poll(0)

    def emit_exec(self, report: dict) -> None:
        self._send(settings.topic_exec, report["cl_ord_id"], report)

    def emit_pos(self, pos: dict) -> None:
        self._send(settings.topic_pos, f"{pos['user_id']}:{pos['symbol']}", pos)

    def emit_pnl(self, pnl: dict) -> None:
        self._send(settings.topic_pnl, pnl["user_id"], pnl)

    def flush(self) -> None:
        self.producer.flush(5)
