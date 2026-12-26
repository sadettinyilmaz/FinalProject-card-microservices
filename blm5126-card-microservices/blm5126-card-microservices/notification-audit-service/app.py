import json
import logging
import os
import sqlite3
import threading
import time

import pika
from fastapi import FastAPI

app = FastAPI(title="notification-audit-service")
DB_PATH = os.getenv("DB_PATH", "/data/audit.db")
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(message)s")
logger = logging.getLogger("notification-audit-service")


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
            ch.queue_declare(queue="audit.dlq", durable=True)
            ch.queue_bind(exchange="card.events.dlx", queue="audit.dlq", routing_key="audit")
            ch.queue_declare(
                queue="audit.v2.queue",
                durable=True,
                arguments={
                    "x-dead-letter-exchange": "card.events.dlx",
                    "x-dead-letter-routing-key": "audit",
                },
            )
            ch.queue_bind(exchange="card.events", queue="audit.v2.queue")
            ch.basic_qos(prefetch_count=1)

            def on_message(channel, method, _props, body):
                try:
                    event = json.loads(body.decode())
                    payload = event["payload"]
                    message = (
                        f"Kart {payload['card_id']} - {payload['merchant']} ({payload['amount']} TL): "
                        f"{payload['status']} ({payload['reason']})"
                    )
                    with get_conn() as db:
                        db.execute(
                            """
                            INSERT OR IGNORE INTO audit_logs
                            (event_type, tx_id, card_id, message, created_at)
                            VALUES (?, ?, ?, ?, ?)
                            """,
                            (
                                event["event_type"],
                                payload["tx_id"],
                                payload["card_id"],
                                message,
                                payload["created_at"],
                            ),
                        )
                    logger.info(
                        json.dumps(
                            {
                                "event": "event_consumed",
                                "service": "notification-audit-service",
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
                                "service": "notification-audit-service",
                                "error": str(exc),
                            }
                        )
                    )
                    channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

            ch.basic_consume(queue="audit.v2.queue", on_message_callback=on_message)
            ch.start_consuming()
        except pika.exceptions.AMQPConnectionError:
            logger.warning("RabbitMQ unavailable; audit consumer will retry")
            time.sleep(2)
        except Exception:
            logger.exception("Audit consumer stopped unexpectedly; retrying")
            time.sleep(2)


@app.on_event("startup")
def startup():
    with get_conn() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS audit_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_type TEXT NOT NULL,
                tx_id TEXT NOT NULL,
                card_id TEXT NOT NULL,
                message TEXT NOT NULL,
                created_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            DELETE FROM audit_logs
            WHERE id NOT IN (
                SELECT MIN(id) FROM audit_logs GROUP BY event_type, tx_id
            )
            """
        )
        conn.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS audit_logs_event_tx ON audit_logs(event_type, tx_id)"
        )
    threading.Thread(target=consume_loop, daemon=True, name="audit-consumer").start()


@app.get("/health")
def health():
    return {"service": "notification-audit-service", "status": "ok"}


@app.get("/logs")
def list_logs():
    with get_conn() as conn:
        rows = conn.execute("SELECT * FROM audit_logs ORDER BY id DESC").fetchall()
    return [dict(r) for r in rows]
