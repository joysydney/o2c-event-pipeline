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

from app.broker import (
    CARRIER_SHIPMENTS_QUEUE,
    declare_topology,
    get_rabbitmq_connection,
)
from app.logging_config import setup_logging

logger = setup_logging("o2c.carrier_simulator")
CONSUMER_NAME = "carrier-simulator"

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://o2c_user:o2c_password@postgres:5432/o2c_db",
)
RABBITMQ_URL = os.getenv(
    "RABBITMQ_URL",
    "amqp://o2c_user:o2c_password@rabbitmq:5672/%2F",
)

running = True


class ShippedLineEvent(BaseModel):
    sku: str
    ordered_qty: int = Field(..., gt=0)
    picked_qty: int = Field(..., ge=0)


class WmsOrderShippedData(BaseModel):
    order_id: UUID
    external_order_ref: str
    customer_id: str
    warehouse_code: str
    lines: list[ShippedLineEvent]


class EventEnvelope(BaseModel):
    event_id: UUID
    event_type: str
    aggregate_type: str
    aggregate_id: UUID
    occurred_at: str
    data: WmsOrderShippedData


def _handle_shutdown(signum: int, _frame: Any) -> None:
    global running
    logger.info("Shutdown signal received", extra={"extra_fields": {"signal": signum}})
    running = False


signal.signal(signal.SIGINT, _handle_shutdown)
signal.signal(signal.SIGTERM, _handle_shutdown)


def calculate_delivered_qty(customer_id: str, picked_qty: int) -> int:
    """
    Deterministic simulation hook:
    - Customers prefixed with 'DAMAGE-' lose 1 unit in transit.
    - All other customers receive 100% of picked_qty.
    """
    if customer_id.upper().startswith("DAMAGE-") and picked_qty > 0:
        return picked_qty - 1
    return picked_qty


def handle_wms_shipped(conn: psycopg.Connection, envelope: EventEnvelope) -> bool:
    ship_data = envelope.data
    tracking_number = f"TRK-{str(ship_data.order_id)[:8].upper()}"

    with conn.transaction():
        with conn.cursor() as cur:
            # 1. Consumer Idempotency Check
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
                    "Duplicate WmsOrderShipped event ignored by Carrier",
                    extra={"extra_fields": {"event_id": str(envelope.event_id)}},
                )
                return False

            delivered_lines = []
            for line in ship_data.lines:
                delivered_qty = calculate_delivered_qty(
                    ship_data.customer_id, line.picked_qty
                )
                cur.execute(
                    """
                    INSERT INTO carrier_deliveries (
                        order_id, sku, delivered_qty, tracking_number, carrier_code
                    )
                    VALUES (%s, %s, %s, %s, 'DHL-FREIGHT')
                    ON CONFLICT (order_id, sku) DO UPDATE
                    SET delivered_qty = EXCLUDED.delivered_qty,
                        tracking_number = EXCLUDED.tracking_number,
                        delivered_at = NOW();
                    """,
                    (ship_data.order_id, line.sku, delivered_qty, tracking_number),
                )
                delivered_lines.append(
                    {
                        "sku": line.sku,
                        "ordered_qty": line.ordered_qty,
                        "picked_qty": line.picked_qty,
                        "delivered_qty": delivered_qty,
                    }
                )

            cur.execute(
                """
                UPDATE orders
                SET status = 'DELIVERED', updated_at = NOW()
                WHERE order_id = %s;
                """,
                (ship_data.order_id,),
            )

            outbox_payload = {
                "order_id": str(ship_data.order_id),
                "external_order_ref": ship_data.external_order_ref,
                "customer_id": ship_data.customer_id,
                "tracking_number": tracking_number,
                "lines": delivered_lines,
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
                VALUES ('ORDER', %s, 'CarrierOrderDelivered', 'o2c.carrier.delivered', %s::jsonb, 'PENDING');
                """,
                (ship_data.order_id, json.dumps(outbox_payload)),
            )

    logger.info(
        "3PL Carrier delivered order; CarrierOrderDelivered recorded in outbox",
        extra={
            "extra_fields": {
                "order_id": str(ship_data.order_id),
                "tracking_number": tracking_number,
                "lines": delivered_lines,
            }
        },
    )
    return True


def run() -> None:
    logger.info("Starting 3PL Carrier Event Simulator worker")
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
                logger.info(
                    "Carrier connected to RabbitMQ and listening on q.carrier.shipments"
                )

            assert channel is not None
            method, _props, body = channel.basic_get(
                queue=CARRIER_SHIPMENTS_QUEUE, auto_ack=False
            )
            if method is None:
                time.sleep(0.3)
                continue

            try:
                envelope = EventEnvelope.model_validate_json(body)
                handle_wms_shipped(db_conn, envelope)
                channel.basic_ack(delivery_tag=method.delivery_tag)
            except (ValidationError, json.JSONDecodeError) as val_err:
                logger.error(
                    "Poison message in q.carrier.shipments; routing to DLQ",
                    extra={"extra_fields": {"error": str(val_err)}},
                )
                channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
            except Exception as proc_err:
                logger.error(
                    "Transient Carrier processing failure; requeueing message",
                    extra={"extra_fields": {"error": str(proc_err)}},
                )
                channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
                time.sleep(1.0)

        except Exception as loop_exc:
            logger.error(
                "Carrier worker connection error; reconnecting",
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
    logger.info("Carrier worker stopped cleanly")


if __name__ == "__main__":
    run()
