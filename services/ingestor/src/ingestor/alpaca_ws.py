# services/ingestor/src/ingestor/alpaca_ws.py
import asyncio, json, backoff
import websockets
from websockets.client import WebSocketClientProtocol
from typing import Iterable, Callable
from .metrics import ws_events, lag_gauge


class AlpacaWS:
    def __init__(self, url: str, key: str, secret: str, feed: str, subs: Iterable[str], symbols: Iterable[str]):
        self.url = url.format(feed=feed)
        self.key = key
        self.secret = secret
        self.subs = list(subs)
        self.symbols = list(symbols)
        self.ws: WebSocketClientProtocol | None = None


    @backoff.on_exception(backoff.expo, (OSError, websockets.WebSocketException), base=1, factor=2, max_time=300)
    async def run(self, on_trade: Callable, on_quote: Callable, on_bar: Callable):
        async with websockets.connect(self.url, ping_interval=20, ping_timeout=20, close_timeout=5) as ws:
            self.ws = ws
            ws_events.labels("connected").inc()
            # auth
            await ws.send(json.dumps({"action":"auth","key": self.key, "secret": self.secret}))
            # subscribe
            channels = []
            if "trades" in self.subs: channels.append({"trade": self.symbols})
            if "quotes" in self.subs: channels.append({"quote": self.symbols})
            if "bars" in self.subs: channels.append({"bar": self.symbols})
            await ws.send(json.dumps({"action":"subscribe", **{k:list(v.values())[0] for d in channels for k,v in d.items()}}))


        async for msg in ws:
            try:
                data = json.loads(msg)
            except Exception:
                continue
            # Alpaca batches messages in arrays; normalize
            batch = data if isinstance(data, list) else [data]
            for item in batch:
                t = item.get("T")
                if t == "t":
                    await on_trade(item)
                elif t == "q":
                    await on_quote(item)
                elif t == "b":
                    await on_bar(item)
                elif t == "success" and item.get("msg") == "connected":
                    ws_events.labels("auth_ok").inc()
                elif t == "error":
                    ws_events.labels("ws_error").inc()
                elif t == "subscription":
                    ws_events.labels("subscribed").inc()
                elif t == "l":
                    # lag heartbeat (if available)
                    try:
                        lag_gauge.set(float(item.get("lag", 0)))
                    except Exception:
                        pass