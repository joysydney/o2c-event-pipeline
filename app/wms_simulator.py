import json
import os
import signal
import time
from typing import Any
from uuid import UUID

import pika
import psycopg
from pydantic import BaseModel, Field, ValidationError
from psycopg.rows import dict_row

from app.broker import WMS_ORDERS_QUEUE, declare_topology, get_rabbitmq_connection
from app.logging_config import setup_logging

logger = setup_logging("o2c.wms_simulator")
CONSUMER_NAME = "wms-simulator"

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://o2c_user:o2c_password@postgres:5432/o2c_db",
)
RABBITMQ_URL = os.getenv(
    "RABBITMQ_URL",
    "amqp://o2c_user:o2c_password@rabbitmq:5672/%2F",
)

running = True


class OrderLineEvent(BaseModel):
    line_number: int
    sku: str
    ordered_qty: int = Field(..., gt=0)
    unit_price: str


class OrderReceivedData(BaseModel):
    order_id: UUID
    external_order_ref: str
    customer_id: str
    currency: str
    total_amount: str
    lines: list[OrderLineEvent]


class EventEnvelope(BaseModel):
    event_id: UUID
    event_type: str
    aggregate_type: str
    aggregate_id: UUID
    occurred_at: str
    data: OrderReceivedData


def _handle_shutdown(signum: int, _frame: Any) -> None:
    global running
    logger.info("Shutdown signal received", extra={"extra_fields": {"signal": signum}})
    running = False


signal.signal(signal.SIGINT, _handle_shutdown)
signal.signal(signal.SIGTERM, _handle_shutdown)


def calculate_picked_qty(customer_id: str, ordered_qty: int) -> int:
    """
    Deterministic simulation hook:
    - Customers prefixed with 'SHORT-' trigger a 1-unit warehouse short pick.
    - All other customers fulfill 100% of ordered_qty.
    """
    if customer_id.upper().startswith("SHORT-") and ordered_qty > 1:
        return ordered_qty - 1
    return ordered_qty


def handle_order_received(conn: psycopg.Connection, envelope: EventEnvelope) -> bool:
    order_data = envelope.data
    with conn.transaction():
        with conn.cursor() as cur:
            # 1. Consumer Idempotency Check (Inbox Pattern)
            cur.execute(
                """
                INSERT INTO processed_events (consumer_name, event_id)
                VALUES (%s, %s)
                ON CONFLICT (consumer_name, event_id) DO NOTHING
                RETURNING event_id;
                """,
                (CONSUMER_NAME, envelope.event_id),
            )
            if cur.fetchone() is None:
                logger.info(
                    "Duplicate OrderReceived event ignored by WMS",
                    extra={"extra_fields": {"event_id": str(envelope.event_id)}},
                )
                return False

            shipped_lines = []
            for line in order_data.lines:
                picked_qty = calculate_picked_qty(
                    order_data.customer_id, line.ordered_qty
                )
                cur.execute(
                    """
                    INSERT INTO wms_shipments (order_id, sku, picked_qty, warehouse_code)
                    VALUES (%s, %s, %s, 'WH-EAST-01')
                    ON CONFLICT (order_id, sku) DO UPDATE
                    SET picked_qty = EXCLUDED.picked_qty,
                        shipped_at = NOW();
                    """,
                    (order_data.order_id, line.sku, picked_qty),
                )
                shipped_lines.append(
                    {
                        "sku": line.sku,
                        "ordered_qty": line.ordered_qty,
                        "picked_qty": picked_qty,
                    }
                )

            cur.execute(
                """
                UPDATE orders
                SET status = 'SHIPPED', updated_at = NOW()
                WHERE order_id = %s;
                """,
                (order_data.order_id,),
            )

            outbox_payload = {
                "order_id": str(order_data.order_id),
                "external_order_ref": order_data.external_order_ref,
                "customer_id": order_data.customer_id,
                "warehouse_code": "WH-EAST-01",
                "lines": shipped_lines,
            }
            cur.execute(
                """
                INSERT INTO outbox_events (
                    aggregate_type,
                    aggregate_id,
                    event_type,
                    routing_key,
                    payload,
                    status
                )
                VALUES ('ORDER', %s, 'WmsOrderShipped', 'o2c.wms.shipped', %s::jsonb, 'PENDING');
                """,
                (order_data.order_id, json.dumps(outbox_payload)),
            )

    logger.info(
        "WMS picked and shipped order; WmsOrderShipped recorded in outbox",
        extra={
            "extra_fields": {
                "order_id": str(order_data.order_id),
                "external_order_ref": order_data.external_order_ref,
                "lines": shipped_lines,
            }
        },
    )
    return True


def run() -> None:
    logger.info("Starting WMS Event Simulator worker")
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
                declare_topology(channel)
                channel.basic_qos(prefetch_count=10)
                logger.info("WMS connected to RabbitMQ and listening on q.wms.orders")

            assert channel is not None
            method, _props, body = channel.basic_get(
                queue=WMS_ORDERS_QUEUE, auto_ack=False
            )
            if method is None:
                time.sleep(0.3)
                continue

            try:
                envelope = EventEnvelope.model_validate_json(body)
                handle_order_received(db_conn, envelope)
                channel.basic_ack(delivery_tag=method.delivery_tag)
            except (ValidationError, json.JSONDecodeError) as val_err:
                logger.error(
                    "Poison message in q.wms.orders; routing to DLQ",
                    extra={"extra_fields": {"error": str(val_err)}},
                )
                channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
            except Exception as proc_err:
                logger.error(
                    "Transient WMS processing failure; requeueing message",
                    extra={"extra_fields": {"error": str(proc_err)}},
                )
                channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
                time.sleep(1.0)

        except Exception as loop_exc:
            logger.error(
                "WMS worker connection error; reconnecting",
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
            time.sleep(2.0)

    for resource in (channel, rmq_conn, db_conn):
        if resource is not None:
            try:
                resource.close()
            except Exception:
                pass
    logger.info("WMS worker stopped cleanly")


if __name__ == "__main__":
    run()
