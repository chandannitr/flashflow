CREATE TABLE outbox (
    sequence_id bigserial PRIMARY KEY,
    event_id uuid UNIQUE NOT NULL,
    order_id uuid NOT NULL,
    topic text NOT NULL,
    payload text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);
CREATE INDEX outstanding_events ON outbox(sequence_id) WHERE published_at IS NULL;
CREATE TABLE processed_events (event_id uuid PRIMARY KEY, processed_at timestamptz NOT NULL DEFAULT now());
