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

CREATE TABLE IF NOT EXISTS inbox (
    order_id uuid PRIMARY KEY,
    processed_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS sales (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    units bigint NOT NULL DEFAULT 0
);
INSERT INTO sales DEFAULT VALUES ON CONFLICT DO NOTHING;

-- Upgrade the original ID-only outbox. Existing orders are immutable.
ALTER TABLE outbox
    ADD COLUMN IF NOT EXISTS payload jsonb,
    ADD COLUMN IF NOT EXISTS lease_id uuid,
    ADD COLUMN IF NOT EXISTS available_at timestamptz NOT NULL DEFAULT now(),
    ADD COLUMN IF NOT EXISTS attempts integer NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS last_error text;

UPDATE outbox e
SET payload = jsonb_build_object('OrderId', o.id, 'Units', o.units)
FROM orders o
WHERE e.order_id = o.id AND e.payload IS NULL;

ALTER TABLE outbox ALTER COLUMN payload SET NOT NULL;
DROP INDEX IF EXISTS pending_events;
CREATE INDEX IF NOT EXISTS outbox_due ON outbox (available_at, created_at, order_id)
    WHERE published_at IS NULL;
