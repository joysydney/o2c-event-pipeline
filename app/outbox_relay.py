import json
import os
import signal
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import pika
import psycopg
from psycopg.rows import dict_row

from app.broker import EXCHANGE_NAME, declare_topology, get_rabbitmq_connection
from app.logging_config import setup_logging

logger = setup_logging("o2c.outbox_relay")

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://o2c_user:o2c_password@postgres:5432/o2c_db",
)
RABBITMQ_URL = os.getenv(
    "RABBITMQ_URL",
    "amqp://o2c_user:o2c_password@rabbitmq:5672/%2F",
)
POLL_INTERVAL_SECONDS = float(os.getenv("OUTBOX_POLL_INTERVAL", "0.5"))
BATCH_SIZE = int(os.getenv("OUTBOX_BATCH_SIZE", "50"))
MAX_RETRIES = int(os.getenv("OUTBOX_MAX_RETRIES", "10"))

running = True


def _handle_shutdown(signum: int, _frame: Any) -> None:
    global running
    logger.info("Shutdown signal received", extra={"extra_fields": {"signal": signum}})
    running = False


signal.signal(signal.SIGINT, _handle_shutdown)
signal.signal(signal.SIGTERM, _handle_shutdown)


def claim_due_events(conn: psycopg.Connection) -> list[dict[str, Any]]:
    """
    Atomically claims due PENDING events (or stale PROCESSING leases) using
    SKIP LOCKED and sets a 15-second visibility lease on next_retry_at.
    """
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                WITH due AS (
                    SELECT event_id
                    FROM outbox_events
                    WHERE (
                        status = 'PENDING'
                        OR (status = 'PROCESSING' AND next_retry_at <= NOW())
                    )
                      AND retry_count < %s
                      AND next_retry_at <= NOW()
                    ORDER BY created_at ASC
                    LIMIT %s
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE outbox_events o
                SET status = 'PROCESSING',
                    next_retry_at = NOW() + INTERVAL '15 seconds'
                FROM due
                WHERE o.event_id = due.event_id
                RETURNING o.event_id, o.aggregate_type, o.aggregate_id,
                          o.event_type, o.routing_key, o.payload, o.retry_count;
                """,
                (MAX_RETRIES, BATCH_SIZE),
            )
            return list(cur.fetchall())


def mark_published(conn: psycopg.Connection, event_id: Any) -> None:
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE outbox_events
                SET status = 'PUBLISHED',
                    published_at = NOW(),
                    last_error = NULL
                WHERE event_id = %s;
                """,
                (event_id,),
            )


def schedule_retry_or_fail(
    conn: psycopg.Connection,
    event_id: Any,
    current_retry: int,
    error_msg: str,
) -> tuple[int, str, datetime]:
    next_retry = current_retry + 1
    new_status = "FAILED" if next_retry >= MAX_RETRIES else "PENDING"
    backoff_seconds = min(2**min(next_retry, 4), 10)
    next_attempt = datetime.now(timezone.utc) + timedelta(seconds=backoff_seconds)

    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE outbox_events
                SET retry_count = %s,
                    status = %s,
                    next_retry_at = %s,
                    last_error = %s
                WHERE event_id = %s;
                """,
                (next_retry, new_status, next_attempt, error_msg[:500], event_id),
            )
    return next_retry, new_status, next_attempt


def process_batch(
    conn: psycopg.Connection,
    channel: pika.adapters.blocking_connection.BlockingChannel,
) -> int:
    events = claim_due_events(conn)
    if not events:
        return 0

    for event in events:
        event_id_str = str(event["event_id"])
        try:
            envelope = {
                "event_id": event_id_str,
                "event_type": event["event_type"],
                "aggregate_type": event["aggregate_type"],
                "aggregate_id": str(event["aggregate_id"]),
                "occurred_at": datetime.now(timezone.utc).isoformat(),
                "data": event["payload"],
            }

            channel.basic_publish(
                exchange=EXCHANGE_NAME,
                routing_key=event["routing_key"],
                body=json.dumps(envelope).encode("utf-8"),
                properties=pika.BasicProperties(
                    message_id=event_id_str,
                    correlation_id=str(event["aggregate_id"]),
                    type=event["event_type"],
                    content_type="application/json",
                    delivery_mode=2,
                ),
                mandatory=True,
            )

            mark_published(conn, event["event_id"])
            logger.info(
                "Outbox event published with broker confirm",
                extra={
                    "extra_fields": {
                        "event_id": event_id_str,
                        "event_type": event["event_type"],
                        "routing_key": event["routing_key"],
                        "aggregate_id": str(event["aggregate_id"]),
                    }
                },
            )
        except Exception as exc:
            next_retry, new_status, next_attempt = schedule_retry_or_fail(
                conn, event["event_id"], event["retry_count"], str(exc)
            )
            logger.error(
                "Outbox publish failed; scheduled non-blocking retry",
                extra={
                    "extra_fields": {
                        "event_id": event_id_str,
                        "retry_count": next_retry,
                        "status": new_status,
                        "next_retry_at": next_attempt.isoformat(),
                        "error": str(exc),
                    }
                },
            )
            raise

    return len(events)


def run() -> None:
    logger.info("Starting hardened Transactional Outbox Relay worker")
    rmq_conn: pika.BlockingConnection | None = None
    channel: pika.adapters.blocking_connection.BlockingChannel | None = None
    db_conn: psycopg.Connection | None = None

    while running:
        try:
            if db_conn is None or db_conn.closed:
                db_conn = psycopg.connect(DATABASE_URL, row_factory=dict_row)

            if rmq_conn is None or rmq_conn.is_closed:
                rmq_conn = get_rabbitmq_connection(RABBITMQ_URL)
                channel = rmq_conn.channel()
                channel.confirm_delivery()
                declare_topology(channel)
                logger.info("Connected to RabbitMQ with Publisher Confirms enabled")

            # Verify broker socket health before claiming DB rows
            rmq_conn.process_data_events(time_limit=0)

            assert channel is not None
            processed = process_batch(db_conn, channel)
            if processed == 0:
                time.sleep(POLL_INTERVAL_SECONDS)

        except Exception as loop_exc:
            logger.error(
                "Relay loop interrupted; resetting connections",
                extra={"extra_fields": {"error": str(loop_exc)}},
            )
            for resource in (channel, rmq_conn, db_conn):
                if resource is not None:
                    try:
                        resource.close()
                    except Exception:
                        pass
            channel = None
            rmq_conn = None
            db_conn = None
            time.sleep(1.5)

    for resource in (channel, rmq_conn, db_conn):
        if resource is not None:
            try:
                resource.close()
            except Exception:
                pass
    logger.info("Outbox Relay worker shut down cleanly")


if __name__ == "__main__":
    run()
