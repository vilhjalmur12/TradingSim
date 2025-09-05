# services/ingestor/src/ingestor/main.py
import asyncio, signal
from prometheus_client import start_http_server
from .config import Cfg
from .logging import logger
from .schemas import normalize_trade, normalize_quote, normalize_bar
from .producer import KafkaProducer
from .alpaca_ws import AlpacaWS


async def main_async():
    cfg = Cfg.load()
    start_http_server(cfg.app.metrics_port)
    logger.info("metrics listening", extra={"port": cfg.app.metrics_port})


    prod = KafkaProducer(
    servers=cfg.kafka.bootstrap_servers,
    client_id=cfg.kafka.client_id,
    compression=cfg.kafka.compression,
    acks=cfg.kafka.acks,
    linger_ms=cfg.kafka.linger_ms,
    batch_size=cfg.kafka.batch_size,
    max_in_flight=cfg.kafka.max_in_flight,
    )


    ws = AlpacaWS(
    url=cfg.alpaca.ws_url,
    key=cfg.alpaca.api_key,
    secret=cfg.alpaca.api_secret,
    feed=cfg.alpaca.data_feed,
    subs=cfg.alpaca.subscribe,
    symbols=cfg.symbols,
    )


    async def on_trade(x):
        prod.produce_json(cfg.topics.trades, normalize_trade(x), key=x.get("S"))


    async def on_quote(x):
        prod.produce_json(cfg.topics.quotes, normalize_quote(x), key=x.get("S"))


    async def on_bar(x):
        prod.produce_json(cfg.topics.bars, normalize_bar(x), key=x.get("S"))


    await ws.run(on_trade, on_quote, on_bar)




def main():
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)


    stop = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)


    task = loop.create_task(main_async())
    try:
        loop.run_until_complete(asyncio.wait_for(stop.wait(), timeout=None))
    finally:
        task.cancel()
        loop.run_until_complete(asyncio.gather(task, return_exceptions=True))
        loop.stop(); loop.close()


if __name__ == "__main__":
    main()