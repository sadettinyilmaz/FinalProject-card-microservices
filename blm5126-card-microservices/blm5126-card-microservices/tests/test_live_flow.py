import json
import os
import time
import unittest
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor

import pika

BASES = {
    "cards": os.getenv("CARD_URL", "http://card-service:8000"),
    "fraud": os.getenv("FRAUD_URL", "http://fraud-service:8000"),
    "transactions": os.getenv("TRANSACTION_URL", "http://transaction-service:8000"),
    "ledger": os.getenv("LEDGER_URL", "http://ledger-service:8000"),
    "audit": os.getenv("AUDIT_URL", "http://notification-audit-service:8000"),
}


def request(service, path, method="GET", body=None, headers=None):
    data = json.dumps(body).encode() if body is not None else None
    request_headers = {"Content-Type": "application/json"}
    request_headers.update(headers or {})
    req = urllib.request.Request(
        BASES[service] + path,
        data=data,
        headers=request_headers,
        method=method,
    )
    try:
        with urllib.request.urlopen(req, timeout=5) as response:
            response_body = response.read()
            if not response_body:
                parsed = None
            elif "json" in response.headers.get("Content-Type", ""):
                parsed = json.loads(response_body)
            else:
                parsed = response_body.decode()
            return response.status, response.headers, parsed
    except urllib.error.HTTPError as error:
        response_body = error.read()
        try:
            parsed = json.loads(response_body)
        except json.JSONDecodeError:
            parsed = response_body.decode()
        return error.code, error.headers, parsed


class LiveFlowTests(unittest.TestCase):
    def test_end_to_end_and_failure_paths(self):
        for service in BASES:
            with self.subTest(service=service):
                status, _, body = request(service, "/health")
                self.assertEqual(status, 200)
                self.assertEqual(body["status"], "ok")

        status, _, card = request(
            "cards",
            "/cards",
            "POST",
            {"holder_name": "Architecture Test", "credit_limit": 30000},
        )
        self.assertEqual(status, 200)

        correlation_id = f"test-{uuid.uuid4()}"
        idempotency_key = f"test-{uuid.uuid4()}"
        tx_input = {
            "card_id": card["card_id"],
            "amount": 1250,
            "merchant": "Architecture Test Merchant",
        }
        status, headers, transaction = request(
            "transactions",
            "/authorize",
            "POST",
            tx_input,
            {
                "Idempotency-Key": idempotency_key,
                "X-Correlation-ID": correlation_id,
            },
        )
        self.assertEqual(status, 200)
        self.assertEqual(transaction["status"], "AUTHORIZED")
        self.assertEqual(headers.get("X-Correlation-ID"), correlation_id)
        self.assertEqual(transaction["correlation_id"], correlation_id)

        status, _, replay = request(
            "transactions",
            "/authorize",
            "POST",
            tx_input,
            {"Idempotency-Key": idempotency_key},
        )
        self.assertEqual(status, 200)
        self.assertTrue(replay["replayed"])
        self.assertEqual(replay["tx_id"], transaction["tx_id"])

        status, _, conflict = request(
            "transactions",
            "/authorize",
            "POST",
            {**tx_input, "amount": 1000},
            {"Idempotency-Key": idempotency_key},
        )
        self.assertEqual(status, 409)
        self.assertIn("Idempotency-Key", conflict["detail"])

        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            _, _, statement = request("ledger", f"/statement/{card['card_id']}")
            _, _, logs = request("audit", "/logs")
            has_ledger = any(item["tx_id"] == transaction["tx_id"] for item in statement["entries"])
            has_audit = any(item["tx_id"] == transaction["tx_id"] for item in logs)
            if has_ledger and has_audit:
                break
            time.sleep(0.25)
        self.assertTrue(has_ledger, "authorized event was not written to Ledger")
        self.assertTrue(has_audit, "authorized event was not written to Audit")
        self.assertEqual(
            sum(item["tx_id"] == transaction["tx_id"] for item in logs),
            1,
            "Audit must be idempotent for a delivered event",
        )

        metrics = ""
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            status, _, metrics = request("transactions", "/metrics")
            if status == 200 and "outbox_pending_events 0" in metrics:
                break
            time.sleep(0.25)
        self.assertEqual(status, 200)
        self.assertIn("outbox_pending_events 0", metrics)
        self.assertIn("transactions_total{status=\"AUTHORIZED\"}", metrics)

        fraud_key = f"fraud-test-{uuid.uuid4()}"
        status, _, declined = request(
            "transactions",
            "/authorize",
            "POST",
            {
                "card_id": card["card_id"],
                "amount": 25000,
                "merchant": "High Amount Test",
            },
            {"Idempotency-Key": fraud_key},
        )
        self.assertEqual(status, 200)
        self.assertEqual(declined["status"], "DECLINED")
        self.assertTrue(declined["reason"].startswith("FRAUD_"))
        _, _, cards = request("cards", "/cards")
        current_card = next(item for item in cards if item["card_id"] == card["card_id"])
        self.assertEqual(current_card["available_limit"], 28750)

        _, _, concurrent_card = request(
            "cards",
            "/cards",
            "POST",
            {"holder_name": "Concurrent Test", "credit_limit": 5000},
        )
        concurrent_key = f"concurrent-{uuid.uuid4()}"
        concurrent_input = {
            "card_id": concurrent_card["card_id"],
            "amount": 1000,
            "merchant": "Concurrent Test Merchant",
        }

        def authorize_concurrently(_):
            return request(
                "transactions",
                "/authorize",
                "POST",
                concurrent_input,
                {"Idempotency-Key": concurrent_key},
            )

        with ThreadPoolExecutor(max_workers=4) as executor:
            concurrent_results = list(executor.map(authorize_concurrently, range(4)))
        self.assertTrue(all(result[0] in (200, 409) for result in concurrent_results))
        status, _, concurrent_replay = request(
            "transactions",
            "/authorize",
            "POST",
            concurrent_input,
            {"Idempotency-Key": concurrent_key},
        )
        self.assertEqual(status, 200)
        self.assertEqual(concurrent_replay["status"], "AUTHORIZED")
        _, _, all_transactions = request("transactions", "/transactions")
        same_key = [item for item in all_transactions if item["idempotency_key"] == concurrent_key]
        self.assertEqual(len(same_key), 1)
        _, _, cards = request("cards", "/cards")
        current_concurrent_card = next(
            item for item in cards if item["card_id"] == concurrent_card["card_id"]
        )
        self.assertEqual(current_concurrent_card["available_limit"], 4000)

        status, _, _ = request(
            "transactions",
            "/authorize",
            "POST",
            {**tx_input, "amount": -1},
            {"Idempotency-Key": f"negative-{uuid.uuid4()}"},
        )
        self.assertEqual(status, 400)

        connection = pika.BlockingConnection(
            pika.ConnectionParameters(
                host=os.getenv("RABBITMQ_HOST", "rabbitmq"),
                connection_attempts=1,
                socket_timeout=5,
            )
        )
        channel = connection.channel()
        channel.basic_publish(
            exchange="card.events",
            routing_key="",
            body=b"not-json",
            properties=pika.BasicProperties(delivery_mode=2),
            mandatory=True,
        )
        connection.close()

        dlq_counts = {"ledger.dlq": 0, "audit.dlq": 0}
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            connection = pika.BlockingConnection(
                pika.ConnectionParameters(
                    host=os.getenv("RABBITMQ_HOST", "rabbitmq"),
                    connection_attempts=1,
                    socket_timeout=5,
                )
            )
            channel = connection.channel()
            dlq_counts = {
                queue: channel.queue_declare(queue=queue, passive=True).method.message_count
                for queue in dlq_counts
            }
            connection.close()
            if all(count > 0 for count in dlq_counts.values()):
                break
            time.sleep(0.25)
        self.assertTrue(all(count > 0 for count in dlq_counts.values()), dlq_counts)


if __name__ == "__main__":
    unittest.main(verbosity=2)
