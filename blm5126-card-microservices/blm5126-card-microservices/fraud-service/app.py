import json
import logging
import os
import uuid
import redis
from fastapi import FastAPI, Request
from pydantic import BaseModel

app = FastAPI(title="fraud-service")
rdb = redis.Redis(host=os.getenv("REDIS_HOST", "redis"), port=6379, decode_responses=True)
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(message)s")
logger = logging.getLogger("fraud-service")


@app.middleware("http")
async def correlation_middleware(request: Request, call_next):
    correlation_id = request.headers.get("X-Correlation-ID") or str(uuid.uuid4())
    response = await call_next(request)
    response.headers["X-Correlation-ID"] = correlation_id
    logger.info(
        json.dumps(
            {
                "event": "http_request",
                "service": "fraud-service",
                "correlation_id": correlation_id,
                "method": request.method,
                "path": request.url.path,
                "status": response.status_code,
            }
        )
    )
    return response


class FraudCheckReq(BaseModel):
    card_id: str
    amount: float
    merchant: str


@app.get("/health")
def health():
    return {"service": "fraud-service", "status": "ok"}


@app.post("/check")
def check_fraud(req: FraudCheckReq):
    key = f"velocity:{req.card_id}"
    tx_count_1m = rdb.incr(key)
    if tx_count_1m == 1:
        rdb.expire(key, 60)

    risk_score = 10
    reasons = []
    if req.amount >= 25000:
        risk_score += 75
        reasons.append("HIGH_AMOUNT")
    if tx_count_1m > 3:
        risk_score += 70
        reasons.append("VELOCITY_LIMIT_EXCEEDED")

    decision = "DECLINE" if risk_score >= 70 else "APPROVE"
    return {
        "decision": decision,
        "risk_score": min(risk_score, 100),
        "tx_count_last_60s": tx_count_1m,
        "reasons": reasons or ["NORMAL"],
    }
