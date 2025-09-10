from __future__ import annotations
import asyncio
import json
import logging
from datetime import datetime, timezone
import uvloop
from fastapi import FastAPI
import uvicorn


from .config import settings
from .consumer import KafkaIn
from .producer import KafkaOut
from .matcher import Matcher
from .pricing import SlippageModel, PartialFillModel
from .state import PositionBook


logging.basicConfig(level=getattr(logging, settings.log_level))
logger = logging.getLogger("simulator")


app = FastAPI()


@app.get("/health")
async def health():
    return {"status": "ok", "version": settings.app_version}


async def run_simulator():
    k_in = KafkaIn()
    k_out = KafkaOut()

    positions = PositionBook()
    matcher = Matcher(
        positions=positions,
        slippage=SlippageModel(settings.seed, settings.slippage_bps),
        partials=PartialFillModel(settings.seed, settings.partial_prob, settings.fill_size_mult),
    )


    try:
        logger.info("Simulator started")
        while True:
            # Prioritize trades to advance market state
            t = k_in.poll_trade(0.01)
            if t:
                matcher.on_trade(t)

            try:
                o = k_in.poll_order(0.01)
                if o:
                    rep = matcher.try_fill(o)
                    if rep:
                        k_out.emit_exec({
                            "ts_exec": rep.ts_exec.isoformat(),
                            "cl_ord_id": rep.cl_ord_id,
                            "exec_id": rep.exec_id,
                            "fill_qty": rep.fill_qty,
                            "fill_price": rep.fill_price,
                            "liquidity": rep.liquidity,
                            "cum_qty": rep.cum_qty,
                            "leaves_qty": rep.leaves_qty,
                            "status": rep.status,
                            "slippage_bps": rep.slippage_bps,
                        })

                        logger.info("Emitted exec report cl_ord_id=%s qty=%s price=%s status=%s",
                                    rep.cl_ord_id, rep.fill_qty, rep.fill_price, rep.status)

                        pos = positions.get(o.user_id, o.symbol)
                        k_out.emit_pos({
                            "ts": datetime.now(timezone.utc).isoformat(),
                            "user_id": o.user_id,
                            "symbol": o.symbol,
                            "qty": pos.qty,
                            "avg_price": round(pos.avg_price, 6),
                            "unrealized_pnl": 0.0, # computed later with quotes
                            "realized_pnl": round(pos.realized, 6),
                        })
            except Exception as e:
                logger.exception("Error while processing order: %s", e)
            await asyncio.sleep(0)
    finally:
        k_out.flush()
        k_in.close()
        logger.info("Simulator stopped")


async def main():
    loop = asyncio.get_running_loop()
    server = uvicorn.Server(uvicorn.Config(app, host="0.0.0.0", port=8089, log_level="info"))
    task_http = asyncio.create_task(server.serve())
    task_sim = asyncio.create_task(run_simulator())
    await asyncio.gather(task_http, task_sim)


if __name__ == "__main__":
    uvloop.run(main())