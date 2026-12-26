import json
import logging
import os
import sqlite3
import threading
import time
import uuid
from datetime import datetime, timezone

import httpx
import pika
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import Response
from pydantic import BaseModel

app = FastAPI(title="transaction-service")
DB_PATH = os.getenv("DB_PATH", "/data/transactions.db")
CARD_URL = os.getenv("CARD_SERVICE_URL", "http://card-service:8000")
FRAUD_URL = os.getenv("FRAUD_SERVICE_URL", "http://fraud-service:8000")
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(message)s")
logger = logging.getLogger("transaction-service")
publisher_started = False


def get_conn():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    return conn


def declare_event_topology(channel):
    channel.exchange_declare(exchange="card.events", exchange_type="fanout", durable=True)
    channel.exchange_declare(exchange="card.events.dlx", exchange_type="direct", durable=True)
    for service in ("ledger", "audit"):
        channel.queue_declare(queue=f"{service}.dlq", durable=True)
        channel.queue_bind(
            exchange="card.events.dlx",
            queue=f"{service}.dlq",
            routing_key=service,
        )
        channel.queue_declare(
            queue=f"{service}.v2.queue",
            durable=True,
            arguments={
                "x-dead-letter-exchange": "card.events.dlx",
                "x-dead-letter-routing-key": service,
            },
        )
        channel.queue_bind(exchange="card.events", queue=f"{service}.v2.queue")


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
                created_at TEXT NOT NULL,
                correlation_id TEXT
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS outbox (
                event_id TEXT PRIMARY KEY,
                event_type TEXT NOT NULL,
                payload TEXT NOT NULL,
                created_at TEXT NOT NULL,
                published_at TEXT,
                attempts INTEGER NOT NULL DEFAULT 0,
                next_attempt_at REAL NOT NULL DEFAULT 0,
                last_error TEXT
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS saga_compensations (
                transaction_id TEXT PRIMARY KEY,
                card_id TEXT NOT NULL,
                amount REAL NOT NULL,
                idempotency_key TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                next_attempt_at REAL NOT NULL DEFAULT 0,
                completed_at TEXT,
                last_error TEXT
            )
            """
        )
        columns = {row["name"] for row in conn.execute("PRAGMA table_info(transactions)")}
        if "correlation_id" not in columns:
            conn.execute("ALTER TABLE transactions ADD COLUMN correlation_id TEXT")


def reconcile_processing_transactions():
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT * FROM transactions WHERE status = 'PROCESSING'"
        ).fetchall()
    for row in rows:
        record = dict(row)
        record["correlation_id"] = record.get("correlation_id") or f"recovery-{uuid.uuid4()}"
        record["status"] = "FAILED"
        record["reason"] = "PROCESS_INTERRUPTED"
        event = {
            "event_id": record["tx_id"],
            "event_type": "TransactionFailed",
            "payload": record,
        }
        with get_conn() as conn:
            conn.execute(
                """
                UPDATE transactions SET status = ?, reason = ?, correlation_id = ?
                WHERE tx_id = ? AND status = 'PROCESSING'
                """,
                ("FAILED", "PROCESS_INTERRUPTED", record["correlation_id"], record["tx_id"]),
            )
            conn.execute(
                """
                INSERT OR IGNORE INTO outbox (event_id, event_type, payload, created_at)
                VALUES (?, 'TransactionFailed', ?, ?)
                """,
                (record["tx_id"], json.dumps(event), record["created_at"]),
            )
            conn.execute(
                """
                INSERT OR IGNORE INTO saga_compensations
                (transaction_id, card_id, amount, idempotency_key)
                VALUES (?, ?, ?, ?)
                """,
                (
                    record["tx_id"],
                    record["card_id"],
                    record["amount"],
                    record["idempotency_key"],
                ),
            )
        logger.error(
            json.dumps(
                {
                    "event": "saga_recovered_after_restart",
                    "tx_id": record["tx_id"],
                    "correlation_id": record["correlation_id"],
                }
            )
        )


def publish_outbox_item():
    with get_conn() as conn:
        item = conn.execute(
            """
            SELECT * FROM outbox
            WHERE published_at IS NULL AND next_attempt_at <= ?
            ORDER BY created_at LIMIT 1
            """,
            (time.time(),),
        ).fetchone()
    if not item:
        return False

    try:
        connection = pika.BlockingConnection(
            pika.ConnectionParameters(
                host=RABBITMQ_HOST,
                connection_attempts=1,
                socket_timeout=5,
                blocked_connection_timeout=5,
                heartbeat=30,
            )
        )
        try:
            channel = connection.channel()
            declare_event_topology(channel)
            channel.confirm_delivery()
            channel.basic_publish(
                exchange="card.events",
                routing_key="",
                body=item["payload"],
                properties=pika.BasicProperties(
                    delivery_mode=2,
                    content_type="application/json",
                    message_id=item["event_id"],
                ),
                mandatory=True,
            )
        finally:
            connection.close()

        with get_conn() as conn:
            conn.execute(
                "UPDATE outbox SET published_at = ?, last_error = NULL WHERE event_id = ?",
                (datetime.now(timezone.utc).isoformat(), item["event_id"]),
            )
        logger.info(json.dumps({"event": "outbox_published", "event_id": item["event_id"]}))
    except Exception as exc:
        attempts = item["attempts"] + 1
        delay = min(2 ** min(attempts, 6), 60)
        with get_conn() as conn:
            conn.execute(
                """
                UPDATE outbox SET attempts = ?, next_attempt_at = ?, last_error = ?
                WHERE event_id = ? AND published_at IS NULL
                """,
                (attempts, time.time() + delay, str(exc)[:500], item["event_id"]),
            )
        logger.warning(
            json.dumps(
                {
                    "event": "outbox_publish_retry",
                    "event_id": item["event_id"],
                    "attempt": attempts,
                    "error": str(exc),
                }
            )
        )
    return True


def outbox_loop():
    while True:
        try:
            if not publish_outbox_item():
                time.sleep(0.5)
        except Exception:
            logger.exception("Outbox publisher loop failed")
            time.sleep(2)


def publish_compensation_item():
    with get_conn() as conn:
        item = conn.execute(
            """
            SELECT * FROM saga_compensations
            WHERE completed_at IS NULL AND next_attempt_at <= ?
            ORDER BY next_attempt_at LIMIT 1
            """,
            (time.time(),),
        ).fetchone()
    if not item:
        return False

    try:
        with httpx.Client(timeout=5.0) as client:
            response = client.post(
                f"{CARD_URL}/internal/release",
                json={
                    "card_id": item["card_id"],
                    "amount": item["amount"],
                    "idempotency_key": item["idempotency_key"],
                },
            )
            response.raise_for_status()
            result = response.json()
        if result.get("released") is not True:
            raise RuntimeError(result.get("reason", "Limit compensation was not confirmed"))
        with get_conn() as conn:
            conn.execute(
                """
                UPDATE saga_compensations SET completed_at = ?, last_error = NULL
                WHERE transaction_id = ?
                """,
                (datetime.now(timezone.utc).isoformat(), item["transaction_id"]),
            )
        logger.info(
            json.dumps(
                {
                    "event": "saga_compensation_completed",
                    "transaction_id": item["transaction_id"],
                }
            )
        )
    except (httpx.HTTPError, ValueError, RuntimeError) as exc:
        attempts = item["attempts"] + 1
        delay = min(2 ** min(attempts, 6), 60)
        with get_conn() as conn:
            conn.execute(
                """
                UPDATE saga_compensations
                SET attempts = ?, next_attempt_at = ?, last_error = ?
                WHERE transaction_id = ? AND completed_at IS NULL
                """,
                (attempts, time.time() + delay, str(exc)[:500], item["transaction_id"]),
            )
        logger.error(
            json.dumps(
                {
                    "event": "saga_compensation_retry",
                    "transaction_id": item["transaction_id"],
                    "attempt": attempts,
                    "error": str(exc),
                }
            )
        )
    return True


def compensation_loop():
    while True:
        try:
            if not publish_compensation_item():
                time.sleep(1)
        except Exception:
            logger.exception("Saga compensation loop failed")
            time.sleep(2)


@app.on_event("startup")
def startup():
    global publisher_started
    init_db()
    reconcile_processing_transactions()
    if not publisher_started:
        threading.Thread(target=outbox_loop, daemon=True, name="outbox-publisher").start()
        threading.Thread(
            target=compensation_loop,
            daemon=True,
            name="saga-compensation",
        ).start()
        publisher_started = True


@app.middleware("http")
async def correlation_middleware(request: Request, call_next):
    correlation_id = request.headers.get("X-Correlation-ID") or str(uuid.uuid4())
    request.state.correlation_id = correlation_id
    response = await call_next(request)
    response.headers["X-Correlation-ID"] = correlation_id
    return response


class AuthReq(BaseModel):
    card_id: str
    amount: float
    merchant: str


@app.get("/health")
def health():
    return {"service": "transaction-service", "status": "ok"}


def add_outbox_event(conn, event_type: str, record: dict):
    event = {
        "event_id": record["tx_id"],
        "event_type": event_type,
        "payload": record,
    }
    conn.execute(
        "INSERT INTO outbox (event_id, event_type, payload, created_at) VALUES (?, ?, ?, ?)",
        (
            record["tx_id"],
            event_type,
            json.dumps(event),
            record["created_at"],
        ),
    )


def finish_transaction(
    record: dict,
    status: str,
    reason: str,
    event_type: str,
    compensation: dict | None = None,
):
    record["status"] = status
    record["reason"] = reason
    with get_conn() as conn:
        conn.execute(
            "UPDATE transactions SET status = ?, reason = ? WHERE tx_id = ?",
            (status, reason, record["tx_id"]),
        )
        add_outbox_event(conn, event_type, record)
        if compensation:
            conn.execute(
                """
                INSERT OR IGNORE INTO saga_compensations
                (transaction_id, card_id, amount, idempotency_key)
                VALUES (?, ?, ?, ?)
                """,
                (
                    record["tx_id"],
                    compensation["card_id"],
                    compensation["amount"],
                    compensation["idempotency_key"],
                ),
            )


def save_processing_transaction(record: dict):
    with get_conn() as conn:
        conn.execute(
            """
            INSERT INTO transactions
            (tx_id, idempotency_key, card_id, amount, merchant, status, reason, created_at, correlation_id)
            VALUES (?, ?, ?, ?, ?, 'PROCESSING', 'IN_PROGRESS', ?, ?)
            """,
            (
                record["tx_id"],
                record["idempotency_key"],
                record["card_id"],
                record["amount"],
                record["merchant"],
                record["created_at"],
                record["correlation_id"],
            ),
        )


def existing_transaction(idempotency_key: str, req: AuthReq):
    with get_conn() as conn:
        prev = conn.execute(
            "SELECT * FROM transactions WHERE idempotency_key = ?",
            (idempotency_key,),
        ).fetchone()
    if not prev:
        return None
    data = dict(prev)
    if (
        data["card_id"] != req.card_id
        or data["amount"] != req.amount
        or data["merchant"] != req.merchant
    ):
        raise HTTPException(
            status_code=409,
            detail="Idempotency-Key daha once farkli bir istek icin kullanildi",
        )
    if data["status"] == "PROCESSING":
        raise HTTPException(status_code=409, detail="Ayni Idempotency-Key icin istek isleniyor")
    data["replayed"] = True
    return data


def call_service(client, url, payload, correlation_id):
    response = client.post(
        url,
        json=payload,
        headers={"X-Correlation-ID": correlation_id},
    )
    response.raise_for_status()
    result = response.json()
    if not isinstance(result, dict):
        raise ValueError(f"Unexpected response from {url}")
    return result


@app.post("/authorize")
def authorize(req: AuthReq, request: Request, idempotency_key: str = Header(..., alias="Idempotency-Key")):
    if req.amount <= 0:
        raise HTTPException(status_code=400, detail="Tutar sifirdan buyuk olmali")

    previous = existing_transaction(idempotency_key, req)
    if previous:
        return previous

    correlation_id = request.state.correlation_id
    created_at = datetime.now(timezone.utc).isoformat()
    record = {
        "tx_id": str(uuid.uuid4())[:10],
        "idempotency_key": idempotency_key,
        "card_id": req.card_id,
        "amount": req.amount,
        "merchant": req.merchant,
        "status": "PROCESSING",
        "reason": "IN_PROGRESS",
        "created_at": created_at,
        "correlation_id": correlation_id,
    }
    try:
        save_processing_transaction(record)
    except sqlite3.IntegrityError:
        previous = existing_transaction(idempotency_key, req)
        if previous:
            return previous
        raise

    reservation = {
        "card_id": req.card_id,
        "amount": req.amount,
        "idempotency_key": idempotency_key,
    }
    with httpx.Client(timeout=5.0) as client:
        try:
            reserve = call_service(
                client,
                f"{CARD_URL}/internal/reserve",
                reservation,
                correlation_id,
            )
            if not isinstance(reserve.get("approved"), bool):
                raise ValueError("Card service returned an invalid reservation decision")
        except (httpx.HTTPError, ValueError) as exc:
            compensation = None
            try:
                release = call_service(
                    client,
                    f"{CARD_URL}/internal/release",
                    reservation,
                    correlation_id,
                )
                if release.get("released") is not True:
                    compensation = reservation
            except (httpx.HTTPError, ValueError):
                compensation = reservation
            reason = "COMPENSATION_PENDING" if compensation else "CARD_SERVICE_UNAVAILABLE"
            finish_transaction(
                record,
                "FAILED",
                reason,
                "TransactionFailed",
                compensation=compensation,
            )
            logger.error(
                json.dumps(
                    {
                        "event": "transaction_failed",
                        "tx_id": record["tx_id"],
                        "correlation_id": correlation_id,
                        "stage": "card_reservation",
                        "error": str(exc),
                    }
                )
            )
            raise HTTPException(
                status_code=503,
                detail={
                    "message": "Kart servisi su anda kullanilamiyor",
                    "transaction_id": record["tx_id"],
                    "compensation": reason,
                },
            ) from exc

        if not reserve.get("approved"):
            status = "DECLINED"
            reason = reserve.get("reason", "CARD_DECLINED")
        else:
            try:
                fraud = call_service(
                    client,
                    f"{FRAUD_URL}/check",
                    {"card_id": req.card_id, "amount": req.amount, "merchant": req.merchant},
                    correlation_id,
                )
                if fraud.get("decision") not in ("APPROVE", "DECLINE"):
                    raise ValueError("Fraud service returned an invalid decision")
            except (httpx.HTTPError, ValueError) as exc:
                compensation = None
                try:
                    release = call_service(
                        client,
                        f"{CARD_URL}/internal/release",
                        reservation,
                        correlation_id,
                    )
                    if release.get("released") is True:
                        compensation_reason = "FRAUD_SERVICE_UNAVAILABLE"
                    else:
                        compensation_reason = "COMPENSATION_PENDING"
                        compensation = reservation
                except (httpx.HTTPError, ValueError) as release_exc:
                    compensation_reason = "COMPENSATION_PENDING"
                    compensation = reservation
                    logger.error(
                        json.dumps(
                            {
                                "event": "saga_compensation_failed",
                                "tx_id": record["tx_id"],
                                "correlation_id": correlation_id,
                                "error": str(release_exc),
                            }
                        )
                    )
                finish_transaction(
                    record,
                    "FAILED",
                    compensation_reason,
                    "TransactionFailed",
                    compensation=compensation,
                )
                raise HTTPException(
                    status_code=503,
                    detail={
                        "message": "Fraud servisi kullanilamiyor",
                        "transaction_id": record["tx_id"],
                        "compensation": compensation_reason,
                    },
                ) from exc

            if fraud.get("decision") == "DECLINE":
                try:
                    release = call_service(
                        client,
                        f"{CARD_URL}/internal/release",
                        reservation,
                        correlation_id,
                    )
                except (httpx.HTTPError, ValueError) as exc:
                    status = "FAILED"
                    reason = "COMPENSATION_PENDING"
                    compensation = reservation
                    logger.error(
                        json.dumps(
                            {
                                "event": "saga_compensation_scheduled",
                                "tx_id": record["tx_id"],
                                "correlation_id": correlation_id,
                                "error": str(exc),
                            }
                        )
                    )
                else:
                    status = "DECLINED"
                    reason = "FRAUD_" + "_".join(fraud.get("reasons", []))
                    if release.get("released") is not True:
                        status = "FAILED"
                        reason = "COMPENSATION_PENDING"
                        compensation = reservation
                if status == "FAILED":
                    finish_transaction(
                        record,
                        status,
                        reason,
                        "TransactionFailed",
                        compensation=compensation,
                    )
                    record["replayed"] = False
                    return record
            else:
                status = "AUTHORIZED"
                reason = "APPROVED"

    event_name = {
        "AUTHORIZED": "TransactionAuthorized",
        "DECLINED": "TransactionDeclined",
        "FAILED": "TransactionFailed",
    }[status]
    finish_transaction(record, status, reason, event_name)
    logger.info(
        json.dumps(
            {
                "event": "transaction_completed",
                "tx_id": record["tx_id"],
                "correlation_id": correlation_id,
                "status": status,
                "reason": reason,
            }
        )
    )
    record["replayed"] = False
    return record


@app.get("/transactions")
def list_transactions():
    with get_conn() as conn:
        rows = conn.execute("SELECT * FROM transactions ORDER BY created_at DESC").fetchall()
    return [dict(r) for r in rows]


@app.get("/metrics")
def metrics():
    with get_conn() as conn:
        statuses = conn.execute(
            "SELECT status, COUNT(*) AS count FROM transactions GROUP BY status"
        ).fetchall()
        pending = conn.execute(
            "SELECT COUNT(*) FROM outbox WHERE published_at IS NULL"
        ).fetchone()[0]
        failed = conn.execute(
            "SELECT COUNT(*) FROM outbox WHERE published_at IS NULL AND attempts > 0"
        ).fetchone()[0]
        pending_compensations = conn.execute(
            "SELECT COUNT(*) FROM saga_compensations WHERE completed_at IS NULL"
        ).fetchone()[0]
    lines = [
        "# HELP transactions_total Transactions by final or in-progress status",
        "# TYPE transactions_total gauge",
    ]
    lines.extend(
        f'transactions_total{{status="{row["status"]}"}} {row["count"]}'
        for row in statuses
    )
    lines.extend(
        [
            "# HELP outbox_pending_events Events not yet confirmed by RabbitMQ",
            "# TYPE outbox_pending_events gauge",
            f"outbox_pending_events {pending}",
            "# HELP outbox_retrying_events Pending events that have been retried",
            "# TYPE outbox_retrying_events gauge",
            f"outbox_retrying_events {failed}",
            "# HELP saga_compensations_pending Limit reservations awaiting release",
            "# TYPE saga_compensations_pending gauge",
            f"saga_compensations_pending {pending_compensations}",
        ]
    )
    return Response(content="\n".join(lines) + "\n", media_type="text/plain; version=0.0.4")


@app.get("/sagas/{transaction_id}")
def get_saga(transaction_id: str):
    with get_conn() as conn:
        transaction = conn.execute(
            "SELECT * FROM transactions WHERE tx_id = ?",
            (transaction_id,),
        ).fetchone()
        if not transaction:
            raise HTTPException(status_code=404, detail="Islem bulunamadi")
        compensation = conn.execute(
            "SELECT * FROM saga_compensations WHERE transaction_id = ?",
            (transaction_id,),
        ).fetchone()
    result = {"transaction": dict(transaction)}
    if compensation:
        data = dict(compensation)
        data["status"] = "COMPLETED" if data["completed_at"] else "PENDING"
        result["compensation"] = data
    return result
