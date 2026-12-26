import json
import logging
import os
import sqlite3
import uuid
from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel

app = FastAPI(title="card-service")
DB_PATH = os.getenv("DB_PATH", "/data/cards.db")
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(message)s")
logger = logging.getLogger("card-service")


@app.middleware("http")
async def correlation_middleware(request: Request, call_next):
    correlation_id = request.headers.get("X-Correlation-ID") or str(uuid.uuid4())
    response = await call_next(request)
    response.headers["X-Correlation-ID"] = correlation_id
    logger.info(
        json.dumps(
            {
                "event": "http_request",
                "service": "card-service",
                "correlation_id": correlation_id,
                "method": request.method,
                "path": request.url.path,
                "status": response.status_code,
            }
        )
    )
    return response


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
            CREATE TABLE IF NOT EXISTS cards (
                card_id TEXT PRIMARY KEY,
                holder_name TEXT NOT NULL,
                masked_pan TEXT NOT NULL,
                credit_limit REAL NOT NULL,
                available_limit REAL NOT NULL,
                status TEXT NOT NULL DEFAULT 'ACTIVE'
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS reservations (
                idempotency_key TEXT PRIMARY KEY,
                card_id TEXT NOT NULL,
                amount REAL NOT NULL,
                status TEXT NOT NULL
            )
            """
        )


class CreateCardReq(BaseModel):
    holder_name: str
    credit_limit: float


class ReserveReq(BaseModel):
    card_id: str
    amount: float
    idempotency_key: str


@app.get("/health")
def health():
    return {"service": "card-service", "status": "ok"}


@app.post("/cards")
def create_card(req: CreateCardReq):
    if req.credit_limit <= 0:
        raise HTTPException(status_code=400, detail="Limit sifirdan buyuk olmali")
    card_id = str(uuid.uuid4())[:8]
    last4 = str(abs(hash(card_id)) % 9000 + 1000)
    masked_pan = f"4543 **** **** {last4}"
    with get_conn() as conn:
        conn.execute(
            "INSERT INTO cards VALUES (?, ?, ?, ?, ?, 'ACTIVE')",
            (card_id, req.holder_name, masked_pan, req.credit_limit, req.credit_limit),
        )
    return {
        "card_id": card_id,
        "holder_name": req.holder_name,
        "masked_pan": masked_pan,
        "credit_limit": req.credit_limit,
        "available_limit": req.credit_limit,
        "status": "ACTIVE",
    }


@app.get("/cards")
def list_cards():
    with get_conn() as conn:
        rows = conn.execute("SELECT * FROM cards").fetchall()
    return [dict(r) for r in rows]


@app.post("/cards/{card_id}/status")
def set_status(card_id: str, status: str):
    if status not in ("ACTIVE", "BLOCKED"):
        raise HTTPException(status_code=400, detail="Gecersiz durum")
    with get_conn() as conn:
        cur = conn.execute("UPDATE cards SET status = ? WHERE card_id = ?", (status, card_id))
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Kart bulunamadi")
    return {"card_id": card_id, "status": status}


@app.post("/internal/reserve")
def reserve_limit(req: ReserveReq):
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        existing = conn.execute(
            "SELECT * FROM reservations WHERE idempotency_key = ?",
            (req.idempotency_key,),
        ).fetchone()
        if existing:
            if existing["card_id"] != req.card_id or existing["amount"] != req.amount:
                return {"approved": False, "reason": "IDEMPOTENCY_KEY_CONFLICT"}
            return {"approved": existing["status"] == "APPROVED", "reason": "IDEMPOTENT_REPLAY"}

        if req.amount <= 0:
            return {"approved": False, "reason": "INVALID_AMOUNT"}

        card = conn.execute("SELECT * FROM cards WHERE card_id = ?", (req.card_id,)).fetchone()
        if not card:
            return {"approved": False, "reason": "CARD_NOT_FOUND"}
        if card["status"] != "ACTIVE":
            return {"approved": False, "reason": "CARD_BLOCKED"}
        if card["available_limit"] < req.amount:
            return {"approved": False, "reason": "INSUFFICIENT_LIMIT"}

        conn.execute(
            "UPDATE cards SET available_limit = ROUND(available_limit - ?, 2) WHERE card_id = ?",
            (req.amount, req.card_id),
        )
        conn.execute(
            "INSERT INTO reservations VALUES (?, ?, ?, 'APPROVED')",
            (req.idempotency_key, req.card_id, req.amount),
        )
    return {"approved": True, "reason": "LIMIT_RESERVED"}


@app.post("/internal/release")
def release_limit(req: ReserveReq):
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        existing = conn.execute(
            "SELECT * FROM reservations WHERE idempotency_key = ?",
            (req.idempotency_key,),
        ).fetchone()
        if not existing:
            return {"released": True, "reason": "NO_RESERVATION_TO_RELEASE"}
        if existing["card_id"] != req.card_id or existing["amount"] != req.amount:
            return {"released": False, "reason": "IDEMPOTENCY_KEY_CONFLICT"}
        if existing["status"] == "RELEASED":
            return {"released": True, "reason": "IDEMPOTENT_REPLAY"}
        if existing["status"] != "APPROVED":
            return {"released": False, "reason": "RESERVATION_NOT_APPROVED"}
        conn.execute(
            "UPDATE cards SET available_limit = ROUND(available_limit + ?, 2) WHERE card_id = ?",
            (existing["amount"], existing["card_id"]),
        )
        conn.execute(
            "UPDATE reservations SET status = 'RELEASED' WHERE idempotency_key = ?",
            (req.idempotency_key,),
        )
    return {"released": True}
