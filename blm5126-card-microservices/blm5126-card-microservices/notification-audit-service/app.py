import json
import os
import sqlite3
import threading
import time
import pika
from fastapi import FastAPI

app = FastAPI(title="notification-audit-service")
DB_PATH = os.getenv("DB_PATH", "/data/audit.db")
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")


def get_conn():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def consume_loop():
    while True:
        try:
            conn = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))
            ch = conn.channel()
            ch.exchange_declare(exchange="card.events", exchange_type="fanout", durable=True)
            ch.queue_declare(queue="audit.queue", durable=True)
            ch.queue_bind(exchange="card.events", queue="audit.queue")

            def on_message(channel, method, _props, body):
                event = json.loads(body.decode())
                p = event["payload"]
                msg = (
                    f"Kart {p['card_id']} - {p['merchant']} ({p['amount']} TL): "
                    f"{p['status']} ({p['reason']})"
                )
                with get_conn() as db:
                    db.execute(
                        "INSERT INTO audit_logs (event_type, tx_id, card_id, message, created_at) VALUES (?, ?, ?, ?, ?)",
                        (event["event_type"], p["tx_id"], p["card_id"], msg, p["created_at"]),
                    )
                channel.basic_ack(delivery_tag=method.delivery_tag)

            ch.basic_consume(queue="audit.queue", on_message_callback=on_message)
            ch.start_consuming()
        except Exception:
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
    threading.Thread(target=consume_loop, daemon=True).start()


@app.get("/health")
def health():
    return {"service": "notification-audit-service", "status": "ok"}


@app.get("/logs")
def list_logs():
    with get_conn() as conn:
        rows = conn.execute("SELECT * FROM audit_logs ORDER BY id DESC").fetchall()
    return [dict(r) for r in rows]
