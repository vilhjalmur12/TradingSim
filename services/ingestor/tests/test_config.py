# services/ingestor/tests/test_config.py
from ingestor.config import Cfg


def test_cfg_symbols_csv(monkeypatch):
    monkeypatch.setenv("SYMBOLS_CSV", "AAPL, msft , TSLA")
    cfg = Cfg.load()
    assert cfg.symbols == ["AAPL","MSFT","TSLA"]