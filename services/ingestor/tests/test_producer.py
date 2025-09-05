# services/ingestor/tests/test_producer.py
from ingestor.producer import KafkaProducer


def test_producer_init():
    kp = KafkaProducer("localhost:9092","test","zstd","all",1,32768,1)
    assert kp is not None