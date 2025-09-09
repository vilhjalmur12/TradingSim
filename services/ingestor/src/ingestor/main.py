import asyncio, signal, os, contextlib
from prometheus_client import start_http_server
from aiohttp import web
from .config import Cfg
from .logging import logger
from .schemas import normalize_trade, normalize_quote, normalize_bar
from .producer import KafkaProducer
from .alpaca_ws import AlpacaWS
from .metrics import build_info

async def main_async():
    cfg = Cfg.load()
    start_http_server(cfg.app.metrics_port)
    logger.info("metrics listening", extra={"port": cfg.app.metrics_port})

    # set build/version gauge
    version = os.getenv("APP_VERSION", "dev")
    build_info.labels(version).set(1)

    prod = KafkaProducer(
        servers=cfg.kafka.bootstrap_servers,
        client_id=cfg.kafka.client_id,
        compression=cfg.kafka.compression,
        acks=cfg.kafka.acks,
        linger_ms=cfg.kafka.linger_ms,
        batch_size=cfg.kafka.batch_size,
        max_in_flight=cfg.kafka.max_in_flight,
    )

    async def poll_kafka():
        try:
            while True:
                prod.poll(0)
                await asyncio.sleep(0.1)
        except asyncio.CancelledError:
            return

    ws = AlpacaWS(
        url=cfg.alpaca.ws_url,
        key=cfg.alpaca.api_key,
        secret=cfg.alpaca.api_secret,
        feed=cfg.alpaca.data_feed,
        subs=cfg.alpaca.subscribe,
        symbols=cfg.symbols,
    )

    async def on_trade(x): prod.produce_json(cfg.topics.trades, normalize_trade(x), key=x.get("S"))
    async def on_quote(x): prod.produce_json(cfg.topics.quotes, normalize_quote(x), key=x.get("S"))
    async def on_bar(x):   prod.produce_json(cfg.topics.bars,   normalize_bar(x),   key=x.get("S"))

    # readiness/health
    app = web.Application()
    async def ok(_): return web.json_response({"status": "ok"})
    app.router.add_get("/health", ok)
    runner = web.AppRunner(app); await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", cfg.app.health_port)
    await site.start()

    poll_task = asyncio.create_task(poll_kafka(), name="kafka-poller")
    try:
        await ws.run(on_trade, on_quote, on_bar)
    finally:
        poll_task.cancel()
        with contextlib.suppress(Exception):
            await poll_task
        prod.flush(5.0)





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