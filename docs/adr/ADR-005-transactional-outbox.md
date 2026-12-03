# ADR-005: Transactional Outbox Pattern

**Status:** Accepted
**Date:** 2026-12-04

## Context

Saga events must be published reliably. If we publish to Kafka then commit DB, a crash between them loses the event. If we commit DB then publish, a crash loses the publish.

## Decision

**Transactional Outbox** — Write events to `outbox` table in the **same DB transaction** as business state. A separate relay publishes to Kafka.

### Schema (each service)
```sql
CREATE TABLE outbox_events (
    event_id UUID PRIMARY KEY,
    aggregate_id UUID NOT NULL,
    event_type VARCHAR(100) NOT NULL,
    payload TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ,
    attempt_count INT NOT NULL DEFAULT 0
);
CREATE INDEX ON outbox_events (published_at) WHERE published_at IS NULL;
```

### Relay (`order-service/OutboxRelay.java`, similar in all services)
```java
@Transactional
@Scheduled(fixedDelay = 1000)
public void publish() {
    var events = outboxRepository.findUnpublished(limit = 32);
    for (var e : events) {
        kafkaTemplate.send(topic, e.aggregateId, e.payload);
        e.publishedAt = Instant.now();
        e.attemptCount++;
    }
}
```

### Consumer Deduplication
```sql
CREATE TABLE processed_events (
    consumer_name VARCHAR,
    event_id UUID,
    processed_at TIMESTAMPTZ,
    PRIMARY KEY (consumer_name, event_id)
);

-- Before processing:
INSERT INTO processed_events (consumer_name, event_id, processed_at)
VALUES (?, ?, now())
ON CONFLICT DO NOTHING;
-- If 0 rows inserted → already processed, skip
```

### Result: Exactly-Once Semantics
- At-least-once Kafka delivery + idempotent consumer = exactly-once business effect
- Verified by `scripts/failure-checks.py` (reset `published_at=null`, replay → no duplicates)

## Why Not Kafka Transactions?
- Kafka transactions require all producers/consumers to use transactional API
- Adds latency (two-phase commit)
- Our outbox is simpler and works with any message broker

## Consequences

### Positive
- Zero event loss (DB durability + relay retry)
- Works with any message broker
- Simple to debug (query `outbox_events`)

### Negative
- Relay adds ~1s latency (configurable)
- Duplicate events possible (relay crash after publish before commit)
- Requires `processed_events` table per consumer

---

*Related: ADR-004 (Saga), ADR-007 (Admission)*