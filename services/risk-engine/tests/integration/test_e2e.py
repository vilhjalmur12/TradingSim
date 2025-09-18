import os
import time
import uuid
import requests
from confluent_kafka import Producer, Consumer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
TOPIC_TRADES = os.getenv("TOPIC_TRADES", "md.trades")
TOPIC_ORDERS = os.getenv("TOPIC_ORDERS", "orders.in")
TOPIC_EXEC   = os.getenv("TOPIC_EXEC",   "exec.reports")
TOPIC_POS    = os.getenv("TOPIC_POS",    "positions")

RISK_URL = os.getenv("RISK_URL", "http://localhost:8091")
SIM_HEALTH = os.getenv("SIM_HEALTH", "http://localhost:8089/health")

SYMBOL = os.getenv("SYMBOL", "AAPL")


def _producer():
    return Producer({
        "bootstrap.servers": BOOTSTRAP,
        "client.id": "it-producer",
        "enable.idempotence": True,
        "compression.type": "zstd",
        "linger.ms": 5,
        "acks": "all",
        "max.in.flight.requests.per.connection": 1,
    })


def _consumer(group_id: str, topic: str):
    c = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": group_id,
        "auto.offset.reset": "end",  # read only new stuff unless we seek
        "enable.auto.commit": True,
    })
    c.subscribe([topic])
    return c


def _dr(err, msg):
    if err:
        raise RuntimeError(f"delivery failed: {err}")


def wait_health(url: str, seconds: int = 10):
    deadline = time.time() + seconds
    last = None
    while time.time() < deadline:
        try:
            r = requests.get(url, timeout=2)
            if r.ok and r.json().get("status") == "ok":
                return
            last = r.text
        except Exception as e:
            last = str(e)
        time.sleep(0.5)
    raise AssertionError(f"health check failed for {url}: {last}")


def wait_consume(c: Consumer, predicate, seconds: int = 5):
    deadline = time.time() + seconds
    while time.time() < deadline:
        msg = c.poll(0.2)
        if not msg or msg.error():
            continue
        val = msg.value()
        if not val:
            continue
        try:
            if predicate(val.decode("utf-8", "ignore")):
                return val
        except Exception:
            pass
    raise AssertionError("timeout waiting for expected message")


def inject_trade(price: float = 100.00):
    p = _producer()
    # keep schema tolerant: {t, symbol, ts, price, size}
    import datetime
    ts = datetime.datetime.utcnow().isoformat(timespec="seconds") + "Z"
    payload = {
        "t": "t",
        "symbol": SYMBOL,
        "ts": ts,
        "price": float(price),
        "size": 50,
        "id": 999999,
        "conditions": ["@"],
        "tape": "C",
    }
    import json
    p.produce(TOPIC_TRADES, key=SYMBOL.encode(), value=json.dumps(payload).encode(), on_delivery=_dr)
    p.flush(5)


def test_allow_then_fill_end_to_end():
    # 0) services healthy
    wait_health(SIM_HEALTH, 15)
    wait_health(f"{RISK_URL}/health", 15)

    # 1) ask Risk — allowed scenario (above loss limit)
    order_id = f"it-{uuid.uuid4().hex[:12]}"
    req = {
        "user_id": "u_it",
        "symbol": SYMBOL,
        "side": "BUY",
        "qty": 3,
        "current_position": 0,
        "daily_realized_pnl": 100.0,
    }
    r = requests.post(f"{RISK_URL}/validate_order", json=req, timeout=3)
    assert r.status_code == 200, r.text
    assert r.json()["allowed"] is True

    # 2) inject a fresh trade so the simulator can price immediately
    inject_trade(100.01)

    # 3) publish order to Kafka
    p = _producer()
    import json, datetime
    order = {
        "ts_client": datetime.datetime.utcnow().isoformat(timespec="seconds") + "Z",
        "cl_ord_id": order_id,
        "user_id": "u_it",
        "symbol": SYMBOL,
        "side": "BUY",
        "type": "MARKET",
        "qty": 3,
        "time_in_force": "DAY",
        "strategy_tag": "it",
    }
    p.produce(TOPIC_ORDERS, key=order_id.encode(), value=json.dumps(order).encode(), on_delivery=_dr)
    p.flush(5)

    # 4) assert exec report arrives
    c_exec = _consumer(group_id=f"it-exec-{uuid.uuid4().hex[:6]}", topic=TOPIC_EXEC)
    msg = wait_consume(c_exec, lambda s: order_id in s, seconds=10)
    s = msg.decode()
    assert '"status": "FILLED"' in s or '"status":"FILLED"' in s
    assert order_id in s

    # 5) assert position update arrives
    c_pos = _consumer(group_id=f"it-pos-{uuid.uuid4().hex[:6]}", topic=TOPIC_POS)
    msg2 = wait_consume(
        c_pos,
        lambda s: '"user_id": "u_it"' in s and f'"symbol": "{SYMBOL}"' in s,
        seconds=10,
    )
    assert f'"symbol": "{SYMBOL}"' in msg2.decode()


def test_risk_blocks_order():
    # This does NOT produce to Kafka; we just assert risk blocks.
    wait_health(f"{RISK_URL}/health", 10)
    req = {
        "user_id": "u_it",
        "symbol": SYMBOL,
        "side": "BUY",
        "qty": 100,
        "current_position": 0,
        "daily_realized_pnl": -9_999.0,  # way below limit
    }
    r = requests.post(f"{RISK_URL}/validate_order", json=req, timeout=3)
    assert r.status_code == 403
    j = r.json()
    assert j["allowed"] is False
    assert any(v["rule"] == "DAILY_LOSS_LIMIT" for v in j["violations"])
