import json
import os
from decimal import Decimal
from typing import Annotated

import psycopg
from fastapi import FastAPI, Header, HTTPException, Query, Response, status
from fastapi.responses import HTMLResponse
from psycopg.errors import UniqueViolation
from psycopg.rows import dict_row

from app.dashboard import EXECUTIVE_DASHBOARD_HTML
from app.logging_config import setup_logging
from app.schemas import OrderCreateRequest, OrderResponse

logger = setup_logging("o2c.api")
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://o2c_user:o2c_password@postgres:5432/o2c_db",
)

app = FastAPI(title="O2C Order Ingestion & Executive Control Tower", version="1.0.0")


@app.get("/", response_class=HTMLResponse, include_in_schema=False)
def executive_dashboard():
    return HTMLResponse(content=EXECUTIVE_DASHBOARD_HTML)


@app.get("/health")
def health_check():
    with psycopg.connect(DATABASE_URL) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1;")
    return {"status": "healthy", "service": "order-ingestion-api"}


@app.get("/api/v1/kpis/summary")
def get_executive_kpis():
    with psycopg.connect(DATABASE_URL, row_factory=dict_row) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    COUNT(*) AS total_orders,
                    COUNT(*) FILTER (WHERE status = 'INVOICED') AS invoiced_orders,
                    COUNT(*) FILTER (WHERE status = 'RECONCILIATION_HOLD') AS held_orders,
                    COALESCE(SUM(total_amount) FILTER (WHERE status = 'INVOICED'), 0.00) AS total_invoiced_revenue,
                    COALESCE(SUM(total_amount) FILTER (WHERE status = 'RECONCILIATION_HOLD'), 0.00) AS revenue_on_hold
                FROM orders;
                """
            )
            order_stats = cur.fetchone()

            cur.execute(
                """
                SELECT COALESCE(
                    AVG(EXTRACT(EPOCH FROM (i.issued_at - o.created_at))),
                    0.0
                ) AS avg_cycle_seconds
                FROM invoices i
                JOIN orders o ON o.order_id = i.order_id;
                """
            )
            cycle_stats = cur.fetchone()

            cur.execute(
                """
                SELECT COUNT(*) AS pending_count
                FROM outbox_events
                WHERE status IN ('PENDING', 'PROCESSING');
                """
            )
            outbox_stats = cur.fetchone()

    completed = order_stats["invoiced_orders"] + order_stats["held_orders"]
    otif_rate = (
        round((order_stats["invoiced_orders"] / completed) * 100.0, 2)
        if completed > 0
        else 100.0
    )

    return {
        "total_orders": order_stats["total_orders"],
        "invoiced_orders": order_stats["invoiced_orders"],
        "held_orders": order_stats["held_orders"],
        "total_invoiced_revenue": str(order_stats["total_invoiced_revenue"]),
        "revenue_on_hold": str(order_stats["revenue_on_hold"]),
        "otif_rate_pct": otif_rate,
        "avg_o2c_cycle_seconds": round(float(cycle_stats["avg_cycle_seconds"]), 3),
        "outbox_pending_count": outbox_stats["pending_count"],
    }


@app.get("/api/v1/orders")
def list_orders(limit: int = Query(default=20, ge=1, le=100)):
    with psycopg.connect(DATABASE_URL, row_factory=dict_row) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    o.order_id,
                    o.external_order_ref,
                    o.customer_id,
                    o.status,
                    o.currency,
                    o.total_amount,
                    o.created_at,
                    i.invoice_number
                FROM orders o
                LEFT JOIN invoices i ON i.order_id = o.order_id
                ORDER BY o.created_at DESC
                LIMIT %s;
                """,
                (limit,),
            )
            return list(cur.fetchall())


@app.get("/api/v1/exceptions")
def list_reconciliation_exceptions(limit: int = Query(default=20, ge=1, le=100)):
    with psycopg.connect(DATABASE_URL, row_factory=dict_row) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    e.exception_id,
                    o.external_order_ref,
                    o.customer_id,
                    e.sku,
                    e.exception_type,
                    e.ordered_qty,
                    e.wms_picked_qty,
                    e.carrier_delivered_qty,
                    e.resolved,
                    e.created_at
                FROM reconciliation_exceptions e
                JOIN orders o ON o.order_id = e.order_id
                ORDER BY e.created_at DESC
                LIMIT %s;
                """,
                (limit,),
            )
            return list(cur.fetchall())


@app.post("/api/v1/orders", response_model=OrderResponse)
def ingest_order(
    payload: OrderCreateRequest,
    response: Response,
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
):
    if not idempotency_key or not idempotency_key.strip():
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Missing required Idempotency-Key header.",
        )

    total_amount = sum(
        (line.unit_price * Decimal(line.ordered_qty) for line in payload.lines),
        Decimal("0.00"),
    ).quantize(Decimal("0.01"))

    with psycopg.connect(DATABASE_URL, row_factory=dict_row) as conn:
        try:
            with conn.transaction():
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO orders (
                            external_order_ref,
                            idempotency_key,
                            customer_id,
                            status,
                            currency,
                            total_amount
                        )
                        VALUES (%s, %s, %s, 'RECEIVED', %s, %s)
                        RETURNING order_id, external_order_ref, idempotency_key,
                                  customer_id, status, currency, total_amount, created_at;
                        """,
                        (
                            payload.external_order_ref,
                            idempotency_key,
                            payload.customer_id,
                            payload.currency.upper(),
                            total_amount,
                        ),
                    )
                    order_row = cur.fetchone()
                    order_id = order_row["order_id"]

                    for line in payload.lines:
                        cur.execute(
                            """
                            INSERT INTO order_lines (
                                order_id, line_number, sku, ordered_qty, unit_price
                            )
                            VALUES (%s, %s, %s, %s, %s);
                            """,
                            (
                                order_id,
                                line.line_number,
                                line.sku,
                                line.ordered_qty,
                                line.unit_price,
                            ),
                        )

                    outbox_payload = {
                        "order_id": str(order_id),
                        "external_order_ref": payload.external_order_ref,
                        "customer_id": payload.customer_id,
                        "currency": payload.currency.upper(),
                        "total_amount": str(total_amount),
                        "lines": [
                            {
                                "line_number": l.line_number,
                                "sku": l.sku,
                                "ordered_qty": l.ordered_qty,
                                "unit_price": str(l.unit_price),
                            }
                            for l in payload.lines
                        ],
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
                        VALUES ('ORDER', %s, 'OrderReceived', 'o2c.order.received', %s::jsonb, 'PENDING');
                        """,
                        (order_id, json.dumps(outbox_payload)),
                    )

            logger.info(
                "Order ingested and outbox event recorded",
                extra={
                    "extra_fields": {
                        "order_id": str(order_id),
                        "external_order_ref": payload.external_order_ref,
                        "idempotency_key": idempotency_key,
                        "total_amount": str(total_amount),
                    }
                },
            )
            response.status_code = status.HTTP_201_CREATED
            return OrderResponse(**order_row, idempotent_replay=False)

        except UniqueViolation:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT order_id, external_order_ref, idempotency_key,
                           customer_id, status, currency, total_amount, created_at
                    FROM orders
                    WHERE idempotency_key = %s;
                    """,
                    (idempotency_key,),
                )
                existing = cur.fetchone()

            if existing:
                logger.info(
                    "Idempotent replay detected; returning existing order",
                    extra={
                        "extra_fields": {
                            "order_id": str(existing["order_id"]),
                            "idempotency_key": idempotency_key,
                        }
                    },
                )
                response.status_code = status.HTTP_200_OK
                return OrderResponse(**existing, idempotent_replay=True)

            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Duplicate external_order_ref with a different Idempotency-Key.",
            )
