# ADR-003: PostgreSQL Authoritative Inventory

**Status:** Accepted
**Date:** 2026-12-04

## Context

Flash sales require **zero overselling** — exactly N orders confirmed for N stock units. Redis is fast but not ACID. We need a source of truth.

## Decision

**PostgreSQL is the authoritative inventory store.** All reservations, commits, releases happen via conditional UPDATE in a single transaction.

### Schema
```sql
CREATE TABLE inventory (
    sale_id UUID PRIMARY KEY,
    total INT NOT NULL CHECK (total >= 0),
    available INT NOT NULL CHECK (available >= 0),
    reserved INT NOT NULL CHECK (reserved >= 0),
    sold INT NOT NULL CHECK (sold >= 0),
    CHECK (available + reserved + sold = total)  -- Critical invariant
);

CREATE TABLE inventory_reservation (
    reservation_id UUID PRIMARY KEY,
    order_id UUID NOT NULL UNIQUE,
    sale_id UUID NOT NULL REFERENCES inventory(sale_id),
    quantity INT NOT NULL CHECK (quantity > 0),
    status VARCHAR(20) NOT NULL CHECK (status IN ('RESERVED','COMMITTED','RELEASED')),
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

### Atomic Reservation
```sql
UPDATE inventory
SET available = available - :qty, reserved = reserved + :qty
WHERE sale_id = :saleId AND available >= :qty;
-- 0 rows affected → reject (optimistic lock via WHERE)
```

### Why Not Redis?
| Concern | PostgreSQL | Redis |
|---------|------------|-------|
| ACID | ✅ | ❌ (single-key only) |
| Failover consistency | ✅ (WAL) | ❌ (data loss possible) |
| Row locking | ✅ (SELECT FOR UPDATE) | ❌ (no cross-key) |
| CHECK constraints | ✅ | ❌ |
| Audit trail | ✅ | ❌ |

### Concurrency
- 10,000 concurrent orders for 1,000 stock → **exactly 1,000 confirmed** (verified)
- PostgreSQL serializes UPDATEs on same row
- Peak waiters: ~23 with 24 clients (pgbench)

### Failure Handling
- Service crash mid-reservation → row lock released, no partial state
- Kafka outage → outbox queues locally, relay retries
- Duplicate commands → idempotency via `order_id` UNIQUE on reservations

## Consequences

### Positive
- **Mathematical guarantee** of zero overselling
- No distributed lock complexity
- Standard SQL, well-understood

### Negative
- Single-row contention at high scale (mitigated: sharding by sale_id)
- Higher latency than Redis (~2-5ms vs ~0.5ms)
- Requires connection pooling (HikariCP)

## Implementation

- `inventory-service/src/main/java/io/flashflow/inventory/InventoryCommands.java`
- Flyway migrations: `V2__inventory.sql`, `V3__reservation_attempt.sql`
- Kafka consumer: `InventoryCommands.java` → `ReserveInventory` / `CommitInventory` / `ReleaseInventory`

---

*Related: ADR-004 (Saga Orchestration), ADR-005 (Transactional Outbox)*