import os
import subprocess
import time
import uuid

import httpx
import pika
import psycopg
from psycopg.rows import dict_row

API_URL = os.getenv("API_URL", "http://localhost:8000")
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://o2c_user:o2c_password@localhost:5432/o2c_db",
)
RABBITMQ_URL = os.getenv(
    "RABBITMQ_URL",
    "amqp://o2c_user:o2c_password@localhost:5672/%2F",
)


def wait_for_order_status(
    external_order_ref: str, expected_statuses: set[str], timeout: float = 20.0
) -> dict:
    deadline = time.time() + timeout
    last_row = None
    while time.time() < deadline:
        with psycopg.connect(DATABASE_URL, row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT * FROM orders WHERE external_order_ref = %s;",
                    (external_order_ref,),
                )
                last_row = cur.fetchone()
                if last_row and last_row["status"] in expected_statuses:
                    return last_row
        time.sleep(0.5)
    raise AssertionError(
        f"Order {external_order_ref} did not reach {expected_statuses} within {timeout}s. Last state: {last_row}"
    )


def test_poison_pill_routed_to_dlq():
    params = pika.URLParameters(RABBITMQ_URL)
    conn = pika.BlockingConnection(params)
    ch = conn.channel()

    # Publish invalid JSON poison message directly to q.wms.orders
    ch.basic_publish(
        exchange="o2c.events",
        routing_key="o2c.order.received",
        body=b"{corrupted-non-json-poison-pill",
        properties=pika.BasicProperties(delivery_mode=2),
    )
    conn.close()

    # Wait for WMS worker to reject poison pill into q.o2c.dlq
    time.sleep(2.5)

    conn = pika.BlockingConnection(params)
    ch = conn.channel()
    dlq_state = ch.queue_declare(queue="q.o2c.dlq", durable=True, passive=True)
    assert dlq_state.method.message_count >= 1, "Poison pill was not routed to q.o2c.dlq"
    conn.close()


def test_carrier_in_transit_loss_creates_exception():
    suffix = uuid.uuid4().hex[:6].upper()
    ref = f"SO-DMG-{suffix}"
    resp = httpx.post(
        f"{API_URL}/api/v1/orders",
        headers={"Idempotency-Key": f"idem-{suffix}"},
        json={
            "external_order_ref": ref,
            "customer_id": "DAMAGE-LOGISTICS",
            "currency": "USD",
            "lines": [
                {"line_number": 1, "sku": "SKU-SENSOR-99", "ordered_qty": 4, "unit_price": "50.00"}
            ],
        },
        timeout=10.0,
    )
    assert resp.status_code == 201

    order = wait_for_order_status(ref, {"RECONCILIATION_HOLD"})
    with psycopg.connect(DATABASE_URL, row_factory=dict_row) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT * FROM reconciliation_exceptions WHERE order_id = %s;",
                (order["order_id"],),
            )
            exc = cur.fetchone()
            assert exc is not None
            assert exc["exception_type"] == "CARRIER_IN_TRANSIT_LOSS"
            assert exc["ordered_qty"] == 4
            assert exc["wms_picked_qty"] == 4
            assert exc["carrier_delivered_qty"] == 3


def test_broker_outage_survived_by_transactional_outbox():
    suffix = uuid.uuid4().hex[:6].upper()
    ref = f"SO-CHAOS-{suffix}"

    # 1. Kill RabbitMQ mid-flight
    subprocess.run(["docker", "compose", "stop", "rabbitmq"], check=True)
    try:
        # 2. Submit order while broker is completely down
        resp = httpx.post(
            f"{API_URL}/api/v1/orders",
            headers={"Idempotency-Key": f"idem-chaos-{suffix}"},
            json={
                "external_order_ref": ref,
                "customer_id": "CUST-RESILIENT",
                "currency": "USD",
                "lines": [
                    {"line_number": 1, "sku": "SKU-DRIVE-04", "ordered_qty": 2, "unit_price": "250.00"}
                ],
            },
            timeout=10.0,
        )
        assert resp.status_code == 201
        order_id = resp.json()["order_id"]

        # Verify event is safely buffered in PostgreSQL outbox as PENDING
        with psycopg.connect(DATABASE_URL, row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT status FROM outbox_events WHERE aggregate_id = %s;",
                    (order_id,),
                )
                row = cur.fetchone()
                assert row is not None
                assert row["status"] == "PENDING"
    finally:
        # 3. Restore RabbitMQ
        subprocess.run(["docker", "compose", "start", "rabbitmq"], check=True)

    # 4. Verify outbox relay recovers automatically and order reaches INVOICED
    order = wait_for_order_status(ref, {"INVOICED"}, timeout=60.0)
    assert str(order["total_amount"]) == "500.00"
