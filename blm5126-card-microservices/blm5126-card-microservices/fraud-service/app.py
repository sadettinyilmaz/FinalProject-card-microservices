import os
import redis
from fastapi import FastAPI
from pydantic import BaseModel

app = FastAPI(title="fraud-service")
rdb = redis.Redis(host=os.getenv("REDIS_HOST", "redis"), port=6379, decode_responses=True)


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
