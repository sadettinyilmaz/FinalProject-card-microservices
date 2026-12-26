# ADR 0001: Reliable transaction events and compensating actions

- **Status:** Accepted
- **Date:** 2026-12-26

## Context

Transaction authorization updates local transaction state and must also notify the Ledger and Audit services. Publishing directly to RabbitMQ after a database commit can lose the event if the process or broker fails between those operations. Authorization also spans services with independent storage: a card limit may be reserved before a fraud decision is available.

## Decision

- Store the transaction's final state and an Outbox event in one SQLite transaction.
- Publish durable Outbox events asynchronously to RabbitMQ and mark them published only after publisher confirmation. Retry transient failures with bounded exponential delay.
- Treat authorization as a Saga. Persist failed limit releases for retry; on service restart, mark unfinished `PROCESSING` transactions as failed and schedule a safe release.
- Assume at-least-once event delivery. Make consumers idempotent using the transaction ID as a unique key and acknowledge only after database work succeeds.
- Send malformed/unprocessable messages to service-specific dead-letter queues for inspection.

## Consequences

- A broker outage does not block the authorization HTTP response; the event remains visible as pending in `GET /metrics` and is published after recovery.
- Consumers must tolerate duplicate delivery. A publisher confirm followed by a crash before the local `published_at` update can cause a replay.
- The sample uses SQLite and one Transaction Service publisher process. Moving to multiple replicas requires a shared database and atomic Outbox row claiming/locking.
- Dead-letter replay is an operator action and is intentionally not automated in this educational prototype.

## Alternatives considered

- **Direct publish after commit:** simpler, but leaves a database/broker dual-write loss window.
- **Distributed two-phase commit:** stronger cross-resource coordination, but introduces coupling and operational complexity that is not justified for this sample.
- **Exactly-once broker delivery:** not assumed; the design uses durable at-least-once delivery plus idempotent consumers.
