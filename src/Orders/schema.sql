CREATE TABLE IF NOT EXISTS orders (
    id uuid PRIMARY KEY,
    units integer NOT NULL CHECK (units BETWEEN 1 AND 10000)
);

-- Exactly one OrderPlaced event per order, so its order ID doubles as the message ID.
CREATE TABLE IF NOT EXISTS outbox (
    order_id uuid PRIMARY KEY REFERENCES orders,
    trace_parent text,
    created_at timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);
CREATE INDEX IF NOT EXISTS pending_events ON outbox (created_at) WHERE published_at IS NULL;

CREATE TABLE IF NOT EXISTS inbox (
    order_id uuid PRIMARY KEY,
    processed_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS sales (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    units bigint NOT NULL DEFAULT 0
);
INSERT INTO sales DEFAULT VALUES ON CONFLICT DO NOTHING;
