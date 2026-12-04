# ADR-001: Event-Driven Order-to-Cash with Transactional Outbox & Automated 3-Way Reconciliation

## Status
Accepted

## Context
Enterprise Order-to-Cash (O2C) workflows span independent operational domains: Order Capture (ERP), Warehouse Fulfillment (WMS), Transportation (3PL Carriers), and Accounts Receivable (Finance). Tightly coupled synchronous REST chains create cascading outages when downstream partners degrade, while dual-writing to PostgreSQL and RabbitMQ without atomicity risks lost orders or unbilled shipments. Furthermore, automatically invoicing customer orders without verifying physical pick and Proof-of-Delivery (POD) quantities causes customer disputes, credit memos, and working-capital leakage.

## Decision
1. **Transactional Outbox + `FOR UPDATE SKIP LOCKED` Relay:** All state transitions commit domain rows and outbound event records in a single PostgreSQL ACID transaction. A decoupled polling relay claims due events with `SKIP LOCKED`, publishes with RabbitMQ Publisher Confirms, and schedules non-blocking exponential backoff (`next_retry_at`).
2. **Consumer Inbox Idempotency (`processed_events`):** Every downstream worker records `event_id` within its local state transaction to guarantee at-most-once business side effects under at-least-once broker delivery.
3. **Automated 3-Way Reconciliation Gate:** Upon `CarrierOrderDelivered`, the reconciliation engine joins `order_lines`, `wms_shipments`, and `carrier_deliveries`. Exact matches auto-issue AR invoices (`INVOICED`); any short-pick or in-transit loss freezes billing (`RECONCILIATION_HOLD`) and logs SKU-level exceptions.

## Consequences
* **Positive:** Zero lost orders during broker outages, zero duplicate invoices under network retries, and immediate financial protection against overbilling discrepancies.
* **Trade-offs:** Introduces sub-second eventual consistency between order capture and invoice generation, requiring operational DLQ monitoring (`dlq_manager.py`).
