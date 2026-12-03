CREATE TABLE sales (
    id uuid PRIMARY KEY, product text NOT NULL, opens_at timestamptz NOT NULL,
    closes_at timestamptz NOT NULL CHECK (closes_at > opens_at), price_minor bigint NOT NULL CHECK(price_minor > 0),
    total int NOT NULL CHECK(total > 0), available int NOT NULL CHECK(available >= 0),
    reserved int NOT NULL DEFAULT 0 CHECK(reserved >= 0), sold int NOT NULL DEFAULT 0 CHECK(sold >= 0),
    CHECK(available::bigint + reserved + sold = total)
);
CREATE TABLE reservations (
    order_id uuid PRIMARY KEY, sale_id uuid NOT NULL REFERENCES sales, quantity int NOT NULL CHECK(quantity > 0),
    amount_minor bigint NOT NULL, state text NOT NULL CHECK(state IN ('RESERVED','COMMITTED','RELEASED'))
);
