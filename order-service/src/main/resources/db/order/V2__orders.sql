CREATE TABLE orders (
    id uuid PRIMARY KEY, subject text NOT NULL, sale_id uuid NOT NULL, request_key text NOT NULL,
    quantity int NOT NULL CHECK(quantity BETWEEN 1 AND 1000), amount_minor bigint NOT NULL DEFAULT 0,
    status text NOT NULL, updated_at timestamptz NOT NULL DEFAULT now(), retries int NOT NULL DEFAULT 0,
    UNIQUE(subject,sale_id)
);
CREATE INDEX reconciliation_due ON orders(updated_at) WHERE status IN ('PAYMENT_PENDING','RECONCILING');
