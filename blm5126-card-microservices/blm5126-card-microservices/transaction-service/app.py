import json
import os
import sqlite3
import uuid
from datetime import datetime, timezone
import httpx
import pika
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel

app = FastAPI(title="transaction-service")
DB_PATH = os.getenv("DB_PATH", "/data/transactions.db")
CARD_URL = os.getenv("CARD_SERVICE_URL", "http://card-service:8000")
FRAUD_URL = os.getenv("FRAUD_SERVICE_URL", "http://fraud-service:8000")
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")


def get_conn():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


@app.on_event("startup")
def init_db():
    with get_conn() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS transactions (
                tx_id TEXT PRIMARY KEY,
                idempotency_key TEXT UNIQUE NOT NULL,
                card_id TEXT NOT NULL,
                amount REAL NOT NULL,
                merchant TEXT NOT NULL,
                status TEXT NOT NULL,
                reason TEXT NOT NULL,
                created_at TEXT NOT NULL
            )
            """
        )


def publish_event(event_type: str, payload: dict):
    conn = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))
    ch = conn.channel()
    ch.exchange_declare(exchange="card.events", exchange_type="fanout", durable=True)
    body = json.dumps({"event_type": event_type, "payload": payload})
    ch.basic_publish(
        exchange="card.events",
        routing_key="",
        body=body,
        properties=pika.BasicProperties(delivery_mode=2),
    )
    conn.close()


class AuthReq(BaseModel):
    card_id: str
    amount: float
    merchant: str


@app.get("/health")
def health():
    return {"service": "transaction-service", "status": "ok"}


@app.post("/authorize")
def authorize(req: AuthReq, idempotency_key: str = Header(..., alias="Idempotency-Key")):
    if req.amount <= 0:
        raise HTTPException(status_code=400, detail="Tutar sifirdan buyuk olmali")

    with get_conn() as conn:
        prev = conn.execute(
            "SELECT * FROM transactions WHERE idempotency_key = ?",
            (idempotency_key,),
        ).fetchone()
        if prev:
            data = dict(prev)
            data["replayed"] = True
            return data

    tx_id = str(uuid.uuid4())[:10]
    created_at = datetime.now(timezone.utc).isoformat()

    with httpx.Client(timeout=5.0) as client:
        reserve = client.post(
            f"{CARD_URL}/internal/reserve",
            json={
                "card_id": req.card_id,
                "amount": req.amount,
                "idempotency_key": idempotency_key,
            },
        ).json()

        if not reserve.get("approved"):
            status = "DECLINED"
            reason = reserve.get("reason", "CARD_DECLINED")
        else:
            fraud = client.post(
                f"{FRAUD_URL}/check",
                json={"card_id": req.card_id, "amount": req.amount, "merchant": req.merchant},
            ).json()
            if fraud.get("decision") == "DECLINE":
                client.post(
                    f"{CARD_URL}/internal/release",
                    json={
                        "card_id": req.card_id,
                        "amount": req.amount,
                        "idempotency_key": idempotency_key,
                    },
                )
                status = "DECLINED"
                reason = "FRAUD_" + "_".join(fraud.get("reasons", []))
            else:
                status = "AUTHORIZED"
                reason = "APPROVED"

    record = {
        "tx_id": tx_id,
        "idempotency_key": idempotency_key,
        "card_id": req.card_id,
        "amount": req.amount,
        "merchant": req.merchant,
        "status": status,
        "reason": reason,
        "created_at": created_at,
    }
    with get_conn() as conn:
        conn.execute(
            "INSERT INTO transactions VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            tuple(record.values()),
        )

    event_name = "TransactionAuthorized" if status == "AUTHORIZED" else "TransactionDeclined"
    publish_event(event_name, record)
    record["replayed"] = False
    return record


@app.get("/transactions")
def list_transactions():
    with get_conn() as conn:
        rows = conn.execute("SELECT * FROM transactions ORDER BY created_at DESC").fetchall()
    return [dict(r) for r in rows]
