from confluent_kafka import Producer
from typing import Optional
import json
from .metrics import msg_out, msg_drop

class KafkaProducer:
    def __init__(self, servers: str, client_id: str, compression: str, acks: str,
                 linger_ms: int, batch_size: int, max_in_flight: int):
        self.p = Producer({
            "bootstrap.servers": servers,
            "client.id": client_id,
            "compression.type": compression,
            "acks": acks,
            "linger.ms": linger_ms,
            "queue.buffering.max.kbytes": max(1024, batch_size // 1024),
            "max.in.flight.requests.per.connection": max_in_flight,
            "enable.idempotence": True,
        })

    def _delivery_report(self, err, msg):
        if err:
            msg_drop.labels("delivery_error").inc()
        else:
            msg_out.labels(msg.topic()).inc()

    def produce_json(self, topic: str, value: dict, key: Optional[str] = None):
        try:
            self.p.produce(topic=topic, key=key, value=json.dumps(value),
                           callback=self._delivery_report)
        except BufferError:
            msg_drop.labels("kafka_buffer").inc()

    def poll(self, timeout: float = 0) -> None:
        self.p.poll(timeout)

    def flush(self, timeout: float = 5.0):
        self.p.flush(timeout)
