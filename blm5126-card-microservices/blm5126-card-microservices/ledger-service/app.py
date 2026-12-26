import json
import logging
import os
import sqlite3
import threading
import time

import pika
from fastapi import FastAPI

app = FastAPI(title="ledger-service")
DB_PATH = os.getenv("DB_PATH", "/data/ledger.db")
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(message)s")
logger = logging.getLogger("ledger-service")


def get_conn():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    return conn


def consume_loop():
    while True:
        try:
            conn = pika.BlockingConnection(
                pika.ConnectionParameters(
                    host=RABBITMQ_HOST,
                    connection_attempts=1,
                    socket_timeout=5,
                    heartbeat=30,
                )
            )
            ch = conn.channel()
            ch.exchange_declare(exchange="card.events", exchange_type="fanout", durable=True)
            ch.exchange_declare(exchange="card.events.dlx", exchange_type="direct", durable=True)
            ch.queue_declare(queue="ledger.dlq", durable=True)
            ch.queue_bind(exchange="card.events.dlx", queue="ledger.dlq", routing_key="ledger")
            ch.queue_declare(
                queue="ledger.v2.queue",
                durable=True,
                arguments={
                    "x-dead-letter-exchange": "card.events.dlx",
                    "x-dead-letter-routing-key": "ledger",
                },
            )
            ch.queue_bind(exchange="card.events", queue="ledger.v2.queue")
            ch.basic_qos(prefetch_count=1)

            def on_message(channel, method, _props, body):
                try:
                    event = json.loads(body.decode())
                    if event.get("event_type") == "TransactionAuthorized":
                        payload = event["payload"]
                        with get_conn() as db:
                            db.execute(
                                """
                                INSERT OR IGNORE INTO ledger_entries
                                (tx_id, card_id, entry_type, amount, merchant, posted_at)
                                VALUES (?, ?, 'DEBIT', ?, ?, ?)
                                """,
                                (
                                    payload["tx_id"],
                                    payload["card_id"],
                                    payload["amount"],
                                    payload["merchant"],
                                    payload["created_at"],
                                ),
                            )
                        logger.info(
                            json.dumps(
                                {
                                    "event": "event_consumed",
                                    "service": "ledger-service",
                                    "tx_id": payload["tx_id"],
                                    "correlation_id": payload.get("correlation_id"),
                                }
                            )
                        )
                    channel.basic_ack(delivery_tag=method.delivery_tag)
                except (ValueError, KeyError, TypeError, sqlite3.Error) as exc:
                    logger.exception(
                        json.dumps(
                            {
                                "event": "message_processing_failed",
                                "service": "ledger-service",
                                "error": str(exc),
                            }
                        )
                    )
                    channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

            ch.basic_consume(queue="ledger.v2.queue", on_message_callback=on_message)
            ch.start_consuming()
        except pika.exceptions.AMQPConnectionError:
            logger.warning("RabbitMQ unavailable; ledger consumer will retry")
            time.sleep(2)
        except Exception:
            logger.exception("Ledger consumer stopped unexpectedly; retrying")
            time.sleep(2)


@app.on_event("startup")
def startup():
    with get_conn() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS ledger_entries (
                tx_id TEXT PRIMARY KEY,
                card_id TEXT NOT NULL,
                entry_type TEXT NOT NULL,
                amount REAL NOT NULL,
                merchant TEXT NOT NULL,
                posted_at TEXT NOT NULL
            )
            """
        )
    threading.Thread(target=consume_loop, daemon=True, name="ledger-consumer").start()


@app.get("/health")
def health():
    return {"service": "ledger-service", "status": "ok"}


@app.get("/entries")
def list_entries():
    with get_conn() as conn:
        rows = conn.execute("SELECT * FROM ledger_entries ORDER BY posted_at DESC").fetchall()
    return [dict(r) for r in rows]


@app.get("/statement/{card_id}")
def get_statement(card_id: str):
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT * FROM ledger_entries WHERE card_id = ? ORDER BY posted_at DESC",
            (card_id,),
        ).fetchall()
    items = [dict(r) for r in rows]
    total_debit = round(sum(i["amount"] for i in items), 2)
    return {"card_id": card_id, "total_debit": total_debit, "count": len(items), "entries": items}
