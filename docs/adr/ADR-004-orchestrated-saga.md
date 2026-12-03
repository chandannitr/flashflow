# ADR-004: Orchestrated Saga for Order Fulfillment

**Status:** Accepted
**Date:** 2026-12-04

## Context

Flash sale order fulfillment spans multiple services: Order → Inventory → Payment → Inventory (commit). We need atomicity across services without distributed transactions.

## Decision

**Orchestrated Saga** — Order service drives the workflow, emits commands, handles responses, and triggers compensations.

### State Machine
```
PENDING → RESERVED → PAYMENT_PENDING → CONFIRMED
                ↓              ↓
            CANCELLED    COMPENSATING → CANCELLED
```

### Why Not Choreography?
| Aspect | Orchestration | Choreography |
|--------|---------------|--------------|
| Debugging | Centralized flow | Distributed traces |
| Compensation | Explicit in orchestrator | Implicit in each service |
| Coupling | Orchestrator knows all | Services only know events |
| Failure handling | Explicit in state machine | Event-driven retries |

### Why Not 2PC / XA?
- Latency: all participants hold locks during prepare
- Availability: coordinator failure blocks all
- Coupling: all services must support XA

## Implementation

### Order Service (`order-service/src/main/java/io/flashflow/order/OrderSaga.java`)
```java
void handle(ReservationCreated e) {
    if (order.status != PENDING) return;  // Guard: ignore duplicate/late
    order.status = RESERVED;
    emit(InitiatePayment);
}

void handle(PaymentSucceeded e) {
    if (order.status != PAYMENT_PENDING) return;
    order.status = CONFIRMED;
    emit(CommitInventory);
}

void handle(PaymentFailed e) {
    if (order.status != PAYMENT_PENDING) return;
    order.status = COMPENSATING;
    emit(ReleaseInventory);
}
```

### Idempotency & Guards
- Every handler checks current state before transition
- Duplicate/out-of-order events are no-ops
- Terminal states (CONFIRMED, CANCELLED) never transition

### Compensation
- `ReleaseInventory` only if reservation status = RESERVED
- Idempotent: duplicate compensation = no-op

## Kafka Topics
| Topic | Direction | Key |
|-------|-----------|-----|
| `inventory.commands.v1` | Order → Inventory | Order ID |
| `inventory.events.v1` | Inventory → Order | Order ID |
| `payment.commands.v1` | Order → Payment | Order ID |
| `payment.events.v1` | Payment → Order | Order ID |
| `order.events.v1` | Order → (audit) | Order ID |

## Consequences

### Positive
- Clear ownership: Order service drives
- Explicit compensation logic
- Testable state machine (E2ESagaIT.java verifies all paths)

### Negative
- Order service couples to Inventory/Payment contracts
- More code in orchestrator
- Saga timeout handling needed (reconciliation job)

---

*Related: ADR-003 (Inventory), ADR-005 (Outbox), ADR-007 (Admission)*