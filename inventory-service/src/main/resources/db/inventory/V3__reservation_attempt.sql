CREATE TABLE reservation_attempts (
    order_id uuid PRIMARY KEY,
    sale_id uuid NOT NULL,
    quantity int NOT NULL CHECK(quantity>0)
);
INSERT INTO reservation_attempts(order_id,sale_id,quantity)
    SELECT order_id,sale_id,quantity FROM reservations;
INSERT INTO reservation_attempts(order_id,sale_id,quantity)
    SELECT order_id,(payload::jsonb->>'saleId')::uuid,(payload::jsonb->>'quantity')::int
    FROM outbox WHERE payload::jsonb->>'type'='InventoryRejected' ON CONFLICT DO NOTHING;
