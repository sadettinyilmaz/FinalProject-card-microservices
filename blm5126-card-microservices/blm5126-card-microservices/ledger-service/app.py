import json
import os
import sqlite3
import threading
import time
import pika
from fastapi import FastAPI

app = FastAPI(title="ledger-service")
DB_PATH = os.getenv("DB_PATH", "/data/ledger.db")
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
            ch.queue_declare(queue="ledger.queue", durable=True)
            ch.queue_bind(exchange="card.events", queue="ledger.queue")

            def on_message(channel, method, _props, body):
                event = json.loads(body.decode())
                if event.get("event_type") == "TransactionAuthorized":
                    p = event["payload"]
                    with get_conn() as db:
                        db.execute(
                            "INSERT OR IGNORE INTO ledger_entries VALUES (?, ?, ?, ?, ?, ?)",
                            (p["tx_id"], p["card_id"], "DEBIT", p["amount"], p["merchant"], p["created_at"]),
                        )
                channel.basic_ack(delivery_tag=method.delivery_tag)

            ch.basic_consume(queue="ledger.queue", on_message_callback=on_message)
            ch.start_consuming()
        except Exception:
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
    threading.Thread(target=consume_loop, daemon=True).start()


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
