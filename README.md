# Event-Driven Order-to-Cash (O2C) Integration Pipeline

An enterprise-grade, fault-tolerant Order-to-Cash backbone connecting **Order Ingestion (ERP)**, **Warehouse Management (WMS)**, **3PL Carrier Proof-of-Delivery**, and **Automated 3-Way Financial Reconciliation**.

## Executive Value Proposition
* **Accelerates Cash Conversion (Lower DSO):** Clean deliveries reconcile automatically and trigger immediate Accounts Receivable invoicing.
* **Prevents Revenue Leakage & Chargebacks:** Discrepancies between ERP ordered, WMS picked, and 3PL delivered quantities automatically freeze billing (`RECONCILIATION_HOLD`).
* **Zero Data Loss Under Failure:** Built on the **Transactional Outbox**, **Consumer Inbox Idempotency**, **Publisher Confirms**, and **Dead-Letter Queues**.

## Quickstart & Visual Dashboards
1. Start the stack: `docker compose up -d --build`
2. Open the **Executive Operations Control Tower**: `http://localhost:8000/`
3. Open the **Interactive API Docs (Swagger)**: `http://localhost:8000/docs`
4. Open the **RabbitMQ Broker Console**: `http://localhost:15672` (`o2c_user` / `o2c_password`)
5. Run Chaos & Resilience Tests: `pytest -v tests/test_chaos_resilience.py`
