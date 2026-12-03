CREATE TABLE payments (
    order_id uuid PRIMARY KEY, amount_minor bigint NOT NULL CHECK(amount_minor>0),
    outcome text NOT NULL CHECK(outcome IN ('PaymentSucceeded','PaymentFailed')),
    visible_at timestamptz NOT NULL, refunded boolean NOT NULL DEFAULT false
);
