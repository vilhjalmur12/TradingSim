# services/ingestor/src/ingestor/metrics.py
from prometheus_client import Counter, Gauge


msg_out = Counter("ingestor_messages_out_total", "Messages produced", ["topic"])
msg_drop = Counter("ingestor_messages_dropped_total", "Messages dropped", ["reason"])
ws_events = Counter("ingestor_ws_events_total", "WS events", ["event"])
lag_gauge = Gauge("ingestor_ws_client_lag_seconds", "WS client-reported lag seconds")

build_info = Gauge("ingestor_build_info", "Build/version info", ["version"])