# services/ingestor/src/ingestor/producer.py
from confluent_kafka import Producer
from typing import Callable
import json
from .metrics import msg_out, msg_drop


class KafkaProducer:
def __init__(self, servers: str, client_id: str, compression: str, acks: str, linger_ms: int, batch_size: int, max_in_flight: int):
    self.p = Producer({
    "bootstrap.servers": servers,
    "client.id": client_id,
    "compression.type": compression,
    "acks": acks,
    "linger.ms": linger_ms,
    "batch.num.messages": 10000,
    "queue.buffering.max.kbytes": batch_size // 1024,
    "max.in.flight.requests.per.connection": max_in_flight,
    "enable.idempotence": True,
    })


def produce_json(self, topic: str, value: dict, key: str | None = None, on_error: Callable | None = None):
    try:
        self.p.produce(topic=topic, key=key, value=json.dumps(value).encode("utf-8"))
        msg_out.labels(topic).inc()
    except BufferError:
        msg_drop.labels("kafka_buffer").inc()


def flush(self, timeout: float = 5.0):
    self.p.flush(timeout)