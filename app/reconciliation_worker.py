import json
import os
import signal
import time
from decimal import Decimal
from typing import Any
from uuid import UUID

import pika
import psycopg
from pydantic import BaseModel, ValidationError
from psycopg.rows import dict_row

from app.broker import (
    RECONCILIATION_QUEUE,
    declare_topology,
    get_rabbitmq_connection,
)
from app.logging_config import setup_logging

logger = setup_logging("o2c.reconciliation")
CONSUMER_NAME = "reconciliation-engine"

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://o2c_user:o2c_password@postgres:5432/o2c_db",
)
RABBITMQ_URL = os.getenv(
    "RABBITMQ_URL",
    "amqp://o2c_user:o2c_password@rabbitmq:5672/%2F",
)

running = True


class CarrierDeliveredData(BaseModel):
    order_id: UUID
    external_order_ref: str
    customer_id: str
    tracking_number: str


class EventEnvelope(BaseModel):
    event_id: UUID
    event_type: str
    aggregate_type: str
    aggregate_id: UUID
    occurred_at: str
    data: CarrierDeliveredData


def _handle_shutdown(signum: int, _frame: Any) -> None:
    global running
    logger.info("Shutdown signal received", extra={"extra_fields": {"signal": signum}})
    running = False


signal.signal(signal.SIGINT, _handle_shutdown)
signal.signal(signal.SIGTERM, _handle_shutdown)


def reconcile_order(conn: psycopg.Connection, envelope: EventEnvelope) -> bool:
    order_id = envelope.data.order_id

    with conn.transaction():
        with conn.cursor() as cur:
            # 1. Consumer Idempotency Gate (Inbox Pattern)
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
                    "Duplicate CarrierOrderDelivered event ignored",
                    extra={"extra_fields": {"event_id": str(envelope.event_id)}},
                )
                return False

            # 2. Fetch ERP Order Header
            cur.execute(
                """
                SELECT order_id, external_order_ref, customer_id, currency, total_amount
                FROM orders
                WHERE order_id = %s
                FOR UPDATE;
                """,
                (order_id,),
            )
            order = cur.fetchone()
            if order is None:
                raise ValueError(f"Order {order_id} not found during reconciliation")

            # 3. Perform True 3-Way Join across ERP Lines, WMS Shipments, and Carrier POD
            cur.execute(
                """
                SELECT
                    ol.line_number,
                    ol.sku,
                    ol.ordered_qty,
                    ol.unit_price,
                    COALESCE(ws.picked_qty, 0) AS picked_qty,
                    COALESCE(cd.delivered_qty, 0) AS delivered_qty
                FROM order_lines ol
                LEFT JOIN wms_shipments ws
                    ON ws.order_id = ol.order_id AND ws.sku = ol.sku
                LEFT JOIN carrier_deliveries cd
                    ON cd.order_id = ol.order_id AND cd.sku = ol.sku
                WHERE ol.order_id = %s
                ORDER BY ol.line_number ASC;
                """,
                (order_id,),
            )
            lines = cur.fetchall()

            exceptions_found: list[dict[str, Any]] = []
            reconciled_total = Decimal("0.00")

            for line in lines:
                ordered = int(line["ordered_qty"])
                picked = int(line["picked_qty"])
                delivered = int(line["delivered_qty"])
                unit_price = Decimal(str(line["unit_price"]))
                reconciled_total += (unit_price * Decimal(delivered)).quantize(
                    Decimal("0.01")
                )

                if picked < ordered:
                    exceptions_found.append(
                        {
                            "sku": line["sku"],
                            "exception_type": "WAREHOUSE_SHORT_PICK",
                            "ordered_qty": ordered,
                            "wms_picked_qty": picked,
                            "carrier_delivered_qty": delivered,
                            "variance_qty": picked - ordered,
                        }
                    )
                if delivered < picked:
                    exceptions_found.append(
                        {
                            "sku": line["sku"],
                            "exception_type": "CARRIER_IN_TRANSIT_LOSS",
                            "ordered_qty": ordered,
                            "wms_picked_qty": picked,
                            "carrier_delivered_qty": delivered,
                            "variance_qty": delivered - picked,
                        }
                    )
                if delivered > ordered:
                    exceptions_found.append(
                        {
                            "sku": line["sku"],
                            "exception_type": "OVER_DELIVERY_VARIANCE",
                            "ordered_qty": ordered,
                            "wms_picked_qty": picked,
                            "carrier_delivered_qty": delivered,
                            "variance_qty": delivered - ordered,
                        }
                    )

            # 4A. Exception Path: Hold Billing & Log Discrepancies
            if exceptions_found:
                for exc in exceptions_found:
                    cur.execute(
                        """
                        INSERT INTO reconciliation_exceptions (
                            order_id, sku, exception_type, ordered_qty,
                            wms_picked_qty, carrier_delivered_qty, details
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb)
                        ON CONFLICT (order_id, sku, exception_type) DO UPDATE
                        SET wms_picked_qty = EXCLUDED.wms_picked_qty,
                            carrier_delivered_qty = EXCLUDED.carrier_delivered_qty,
                            details = EXCLUDED.details;
                        """,
                        (
                            order_id,
                            exc["sku"],
                            exc["exception_type"],
                            exc["ordered_qty"],
                            exc["wms_picked_qty"],
                            exc["carrier_delivered_qty"],
                            json.dumps(exc),
                        ),
                    )

                cur.execute(
                    """
                    UPDATE orders
                    SET status = 'RECONCILIATION_HOLD', updated_at = NOW()
                    WHERE order_id = %s;
                    """,
                    (order_id,),
                )

                outbox_payload = {
                    "order_id": str(order_id),
                    "external_order_ref": order["external_order_ref"],
                    "customer_id": order["customer_id"],
                    "expected_amount": str(order["total_amount"]),
                    "deliverable_amount": str(reconciled_total),
                    "exceptions": exceptions_found,
                }
                cur.execute(
                    """
                    INSERT INTO outbox_events (
                        aggregate_type, aggregate_id, event_type,
                        routing_key, payload, status
                    )
                    VALUES ('ORDER', %s, 'ReconciliationExceptionRaised', 'o2c.reconciliation.exception', %s::jsonb, 'PENDING');
                    """,
                    (order_id, json.dumps(outbox_payload)),
                )

                logger.warning(
                    "3-Way Reconciliation FAILED; order placed on RECONCILIATION_HOLD",
                    extra={
                        "extra_fields": {
                            "order_id": str(order_id),
                            "external_order_ref": order["external_order_ref"],
                            "exceptions": exceptions_found,
                        }
                    },
                )
                return True

            # 4B. Happy Path: 100% 3-Way Match -> Auto-Issue AR Invoice
            invoice_number = f"INV-{order['external_order_ref']}"
            cur.execute(
                """
                INSERT INTO invoices (
                    invoice_number, order_id, customer_id, currency, invoiced_amount, status
                )
                VALUES (%s, %s, %s, %s, %s, 'ISSUED')
                ON CONFLICT (order_id) DO NOTHING
                RETURNING invoice_id, invoice_number, invoiced_amount, issued_at;
                """,
                (
                    invoice_number,
                    order_id,
                    order["customer_id"],
                    order["currency"],
                    reconciled_total,
                ),
            )
            inv_row = cur.fetchone()

            cur.execute(
                """
                UPDATE orders
                SET status = 'INVOICED', updated_at = NOW()
                WHERE order_id = %s;
                """,
                (order_id,),
            )

            outbox_payload = {
                "invoice_id": str(inv_row["invoice_id"]) if inv_row else None,
                "invoice_number": invoice_number,
                "order_id": str(order_id),
                "external_order_ref": order["external_order_ref"],
                "customer_id": order["customer_id"],
                "currency": order["currency"],
                "invoiced_amount": str(reconciled_total),
            }
            cur.execute(
                """
                INSERT INTO outbox_events (
                    aggregate_type, aggregate_id, event_type,
                    routing_key, payload, status
                )
                VALUES ('ORDER', %s, 'OrderInvoiced', 'o2c.order.invoiced', %s::jsonb, 'PENDING');
                """,
                (order_id, json.dumps(outbox_payload)),
            )

            logger.info(
                "3-Way Reconciliation PASSED; AR invoice issued",
                extra={
                    "extra_fields": {
                        "order_id": str(order_id),
                        "external_order_ref": order["external_order_ref"],
                        "invoice_number": invoice_number,
                        "invoiced_amount": str(reconciled_total),
                    }
                },
            )
            return True


def run() -> None:
    logger.info("Starting Automated 3-Way Reconciliation Engine")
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
                    "Reconciliation Engine connected and listening on q.reconciliation.events"
                )

            assert channel is not None
            method, _props, body = channel.basic_get(
                queue=RECONCILIATION_QUEUE, auto_ack=False
            )
            if method is None:
                time.sleep(0.3)
                continue

            try:
                envelope = EventEnvelope.model_validate_json(body)
                reconcile_order(db_conn, envelope)
                channel.basic_ack(delivery_tag=method.delivery_tag)
            except (ValidationError, json.JSONDecodeError) as val_err:
                logger.error(
                    "Poison message in q.reconciliation.events; routing to DLQ",
                    extra={"extra_fields": {"error": str(val_err)}},
                )
                channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
            except Exception as proc_err:
                logger.error(
                    "Transient Reconciliation failure; requeueing message",
                    extra={"extra_fields": {"error": str(proc_err)}},
                )
                channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
                time.sleep(1.0)

        except Exception as loop_exc:
            logger.error(
                "Reconciliation worker connection error; reconnecting",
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
    logger.info("Reconciliation Engine stopped cleanly")


if __name__ == "__main__":
    run()
