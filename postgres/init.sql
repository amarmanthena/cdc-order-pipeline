-- Serving tables written by the stream processor (idempotent upserts).
CREATE TABLE IF NOT EXISTS enriched_orders (
    order_id      BIGINT PRIMARY KEY,
    customer_id   BIGINT        NOT NULL,
    customer_name TEXT,
    customer_tier TEXT,
    status        TEXT          NOT NULL,
    amount        NUMERIC(12,2) NOT NULL,
    created_at    TIMESTAMPTZ,
    processed_at  TIMESTAMPTZ   NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS customer_order_totals (
    customer_id  BIGINT PRIMARY KEY,
    order_count  BIGINT        NOT NULL,
    total_amount NUMERIC(14,2) NOT NULL,
    updated_at   TIMESTAMPTZ   NOT NULL DEFAULT now()
);
