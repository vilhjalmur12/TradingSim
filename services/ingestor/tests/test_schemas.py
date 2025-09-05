# services/ingestor/tests/test_schemas.py
from ingestor.schemas import normalize_trade


def test_normalize_trade_minimal():
    x = {"T":"t","S":"AAPL","t":123,"p":100.1,"s":10}
    y = normalize_trade(x)
    assert y["symbol"] == "AAPL" and y["price"] == 100.1 and y["size"] == 10