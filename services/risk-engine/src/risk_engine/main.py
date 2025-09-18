from __future__ import annotations
import logging
from fastapi import FastAPI
from fastapi.responses import JSONResponse
import uvicorn

from .config import settings
from .models import ValidateOrderRequest
from .rules import validate
from .kafka import RiskKafka

logging.basicConfig(level=getattr(logging, settings.log_level))
log = logging.getLogger("risk")

app = FastAPI()
kafka = RiskKafka()

@app.get("/health")
async def health():
    return {"status": "ok", "version": settings.app_version}

@app.post("/validate_order")
async def validate_order(req: ValidateOrderRequest):
    resp = validate(req)
    # emit to Kafka for audit / monitoring
    kafka.emit_validation(req, resp)
    status = 200 if resp.allowed else 403
    return JSONResponse(content=resp.model_dump(), status_code=status)

def run():
    uvicorn.run(app, host="0.0.0.0", port=settings.port, log_level="info")

if __name__ == "__main__":
    run()
