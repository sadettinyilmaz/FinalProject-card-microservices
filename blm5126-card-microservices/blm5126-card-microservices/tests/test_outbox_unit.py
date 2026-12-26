import json
import os
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import app


class OutboxTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.previous_db_path = app.DB_PATH
        app.DB_PATH = os.path.join(self.temp_dir.name, "transactions.db")
        app.init_db()

    def tearDown(self):
        app.DB_PATH = self.previous_db_path
        self.temp_dir.cleanup()

    def make_record(self):
        return {
            "tx_id": "tx-outbox-test",
            "idempotency_key": "idempotency-outbox-test",
            "card_id": "card-test",
            "amount": 125,
            "merchant": "Outbox Test",
            "status": "AUTHORIZED",
            "reason": "APPROVED",
            "created_at": "2026-01-01T00:00:00+00:00",
            "correlation_id": "correlation-test",
        }

    def save_authorized_event(self, record):
        app.save_processing_transaction(record)
        app.finish_transaction(record, "AUTHORIZED", "APPROVED", "TransactionAuthorized")

    def test_transaction_and_outbox_event_share_a_commit(self):
        record = self.make_record()
        self.save_authorized_event(record)

        with app.get_conn() as conn:
            transaction = conn.execute(
                "SELECT status FROM transactions WHERE tx_id = ?",
                (record["tx_id"],),
            ).fetchone()
            event = conn.execute(
                "SELECT payload FROM outbox WHERE event_id = ?",
                (record["tx_id"],),
            ).fetchone()

        self.assertEqual(transaction["status"], "AUTHORIZED")
        self.assertEqual(json.loads(event["payload"])["payload"]["correlation_id"], "correlation-test")

    def test_interrupted_saga_is_failed_and_scheduled_for_compensation_on_restart(self):
        record = self.make_record()
        app.save_processing_transaction(record)

        app.reconcile_processing_transactions()
        app.reconcile_processing_transactions()

        with app.get_conn() as conn:
            transaction = conn.execute(
                "SELECT status, reason FROM transactions WHERE tx_id = ?",
                (record["tx_id"],),
            ).fetchone()
            event = conn.execute(
                "SELECT event_type FROM outbox WHERE event_id = ?",
                (record["tx_id"],),
            ).fetchone()
            compensation = conn.execute(
                "SELECT transaction_id FROM saga_compensations WHERE transaction_id = ?",
                (record["tx_id"],),
            ).fetchone()
        self.assertEqual(transaction["status"], "FAILED")
        self.assertEqual(transaction["reason"], "PROCESS_INTERRUPTED")
        self.assertEqual(event["event_type"], "TransactionFailed")
        self.assertEqual(compensation["transaction_id"], record["tx_id"])

    def test_failed_publish_retries_then_marks_confirmed_event(self):
        record = self.make_record()
        self.save_authorized_event(record)

        with patch.object(app.pika, "BlockingConnection", side_effect=RuntimeError("broker offline")):
            self.assertTrue(app.publish_outbox_item())
        with app.get_conn() as conn:
            row = conn.execute(
                "SELECT attempts, published_at FROM outbox WHERE event_id = ?",
                (record["tx_id"],),
            ).fetchone()
        self.assertEqual(row["attempts"], 1)
        self.assertIsNone(row["published_at"])

        with app.get_conn() as conn:
            conn.execute(
                "UPDATE outbox SET next_attempt_at = 0 WHERE event_id = ?",
                (record["tx_id"],),
            )
        channel = MagicMock()
        connection = MagicMock()
        connection.channel.return_value = channel
        with patch.object(app.pika, "BlockingConnection", return_value=connection):
            self.assertTrue(app.publish_outbox_item())

        channel.confirm_delivery.assert_called_once()
        channel.basic_publish.assert_called_once()
        self.assertTrue(channel.basic_publish.call_args.kwargs["mandatory"])
        connection.close.assert_called_once()
        with app.get_conn() as conn:
            row = conn.execute(
                "SELECT attempts, published_at FROM outbox WHERE event_id = ?",
                (record["tx_id"],),
            ).fetchone()
        self.assertEqual(row["attempts"], 1)
        self.assertIsNotNone(row["published_at"])

    def test_saga_compensation_retries_until_limit_release_is_confirmed(self):
        record = self.make_record()
        with app.get_conn() as conn:
            conn.execute(
                """
                INSERT INTO saga_compensations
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

        with patch.object(
            app.httpx,
            "Client",
            side_effect=app.httpx.ConnectError("card service offline"),
        ):
            self.assertTrue(app.publish_compensation_item())
        with app.get_conn() as conn:
            item = conn.execute(
                "SELECT completed_at, attempts FROM saga_compensations WHERE transaction_id = ?",
                (record["tx_id"],),
            ).fetchone()
            conn.execute(
                "UPDATE saga_compensations SET next_attempt_at = 0 WHERE transaction_id = ?",
                (record["tx_id"],),
            )
        self.assertIsNone(item["completed_at"])
        self.assertEqual(item["attempts"], 1)

        client = MagicMock()
        response = client.__enter__.return_value.post.return_value
        response.json.return_value = {"released": True}
        with patch.object(app.httpx, "Client", return_value=client):
            self.assertTrue(app.publish_compensation_item())
        with app.get_conn() as conn:
            item = conn.execute(
                "SELECT completed_at, attempts FROM saga_compensations WHERE transaction_id = ?",
                (record["tx_id"],),
            ).fetchone()
        self.assertIsNotNone(item["completed_at"])
        self.assertEqual(item["attempts"], 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
