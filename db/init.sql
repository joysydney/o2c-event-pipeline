CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- 1. Core Order Header (System of Record)
CREATE TABLE IF NOT EXISTS orders (
    order_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    external_order_ref VARCHAR(64) NOT NULL UNIQUE,
    idempotency_key VARCHAR(128) NOT NULL UNIQUE,
    customer_id VARCHAR(64) NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'RECEIVED',
    currency CHAR(3) NOT NULL DEFAULT 'USD',
    total_amount NUMERIC(12, 2) NOT NULL CHECK (total_amount >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. Order Line Items
CREATE TABLE IF NOT EXISTS order_lines (
    line_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id UUID NOT NULL REFERENCES orders(order_id) ON DELETE CASCADE,
    line_number INT NOT NULL,
    sku VARCHAR(64) NOT NULL,
    ordered_qty INT NOT NULL CHECK (ordered_qty > 0),
    unit_price NUMERIC(12, 2) NOT NULL CHECK (unit_price >= 0),
    UNIQUE (order_id, line_number)
);

-- 3. Transactional Outbox (Guaranteed Event Delivery)
CREATE TABLE IF NOT EXISTS outbox_events (
    event_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type VARCHAR(64) NOT NULL,
    aggregate_id UUID NOT NULL,
    event_type VARCHAR(64) NOT NULL,
    routing_key VARCHAR(128) NOT NULL,
    payload JSONB NOT NULL,
    status VARCHAR(24) NOT NULL DEFAULT 'PENDING',
    retry_count INT NOT NULL DEFAULT 0,
    last_error TEXT,
    next_retry_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_outbox_due
    ON outbox_events (status, next_retry_at, created_at)
    WHERE status = 'PENDING';

-- 4. Automated 3-Way Reconciliation Discrepancies
CREATE TABLE IF NOT EXISTS reconciliation_exceptions (
    exception_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id UUID NOT NULL REFERENCES orders(order_id) ON DELETE CASCADE,
    sku VARCHAR(64) NOT NULL,
    exception_type VARCHAR(64) NOT NULL,
    ordered_qty INT NOT NULL,
    wms_picked_qty INT,
    carrier_delivered_qty INT,
    details JSONB,
    resolved BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 5. Consumer Idempotency Ledger (Inbox Pattern)
CREATE TABLE IF NOT EXISTS processed_events (
    consumer_name VARCHAR(64) NOT NULL,
    event_id UUID NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (consumer_name, event_id)
);

-- 6. WMS Execution Records (Warehouse Pick & Pack)
CREATE TABLE IF NOT EXISTS wms_shipments (
    shipment_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id UUID NOT NULL REFERENCES orders(order_id) ON DELETE CASCADE,
    sku VARCHAR(64) NOT NULL,
    picked_qty INT NOT NULL CHECK (picked_qty >= 0),
    warehouse_code VARCHAR(32) NOT NULL DEFAULT 'WH-EAST-01',
    shipped_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (order_id, sku)
);

-- 7. 3PL Carrier Proof-of-Delivery Records
CREATE TABLE IF NOT EXISTS carrier_deliveries (
    delivery_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id UUID NOT NULL REFERENCES orders(order_id) ON DELETE CASCADE,
    sku VARCHAR(64) NOT NULL,
    delivered_qty INT NOT NULL CHECK (delivered_qty >= 0),
    tracking_number VARCHAR(64) NOT NULL,
    carrier_code VARCHAR(32) NOT NULL DEFAULT 'DHL-FREIGHT',
    delivered_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (order_id, sku)
);


-- 8. Accounts Receivable Invoices (Cash Trigger)
CREATE TABLE IF NOT EXISTS invoices (
    invoice_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    invoice_number VARCHAR(64) NOT NULL UNIQUE,
    order_id UUID NOT NULL UNIQUE REFERENCES orders(order_id) ON DELETE CASCADE,
    customer_id VARCHAR(64) NOT NULL,
    currency CHAR(3) NOT NULL DEFAULT 'USD',
    invoiced_amount NUMERIC(12, 2) NOT NULL CHECK (invoiced_amount >= 0),
    status VARCHAR(32) NOT NULL DEFAULT 'ISSUED',
    issued_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_recon_exception_unique
    ON reconciliation_exceptions (order_id, sku, exception_type);