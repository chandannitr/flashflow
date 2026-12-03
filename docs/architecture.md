# FlashFlow Architecture

## System Overview

```mermaid
flowchart TB
    subgraph Client["Client"]
        U[Buyer Browser/App]
        A[Admin Dashboard]
    end

    subgraph Edge["Edge Layer"]
        NGINX[NGINX :8080]
    end

    subgraph Gateway["API Gateway"]
        GW[Spring Cloud Gateway :8080]
        RL[Rate Limiter<br/>Redis Token Bucket]
    end

    subgraph Admission["Admission Service"]
        AD[Admission Service :8080]
        AQ[Queue<br/>Redis Sorted Set]
        AT[Token Store<br/>Redis Hash]
    end

    subgraph Orders["Order Service"]
        OR[Order Service :8080]
        OD[(Orders DB<br/>PostgreSQL)]
        OOB[Outbox Table]
        OCON[Saga Orchestrator]
    end

    subgraph Inventory["Inventory Service"]
        IV[Inventory Service :8080]
        IDB[(Inventory DB<br/>PostgreSQL)]
        IVOB[Outbox Table]
        IVC[Command Consumer]
    end

    subgraph Payment["Payment Service"]
        PY[Payment Service :8080]
        PDB[(Payment DB<br/>PostgreSQL)]
        PYOB[Outbox Table]
        PYC[Command Consumer]
    end

    subgraph MessageBus["Message Bus"]
        KAFKA[Kafka KRaft]
    end

    subgraph State["State Stores"]
        REDIS[(Redis)]
    end

    U --> NGINX
    A --> NGINX
    NGINX --> GW
    GW --> RL
    GW --> AD
    GW --> OR
    GW --> IV
    AD --> AQ
    AD --> AT
    AD --> IV
    OR --> OD
    OR --> OOB
    OR --> OCON
    IV --> IDB
    IV --> IVOB
    IV --> IVC
    PY --> PDB
    PY --> PYOB
    PY --> PYC
    OCON --> KAFKA
    IVC --> KAFKA
    PYC --> KAFKA
    KAFKA --> OR
    KAFKA --> IV
    KAFKA --> PY
    GW --> REDIS
    AD --> REDIS
```

---

## Data Flow: Hot Sale Purchase

```mermaid
sequenceDiagram
    participant Buyer
    participant NGINX
    participant Gateway
    participant Redis
    participant Admission
    participant Orders
    participant Inventory
    participant Kafka
    participant Payment

    Buyer->>NGINX: GET /v1/sales/{id}
    NGINX->>Gateway: Forward
    Gateway->>Redis: Rate limit check
    Redis-->>Gateway: Allow/Reject
    Gateway-->>Buyer: Sale details

    Buyer->>NGINX: POST /v1/sales/{id}/queue
    NGINX->>Admission: Join queue
    Admission->>Redis: ZADD ticket (score=timestamp)
    Redis-->>Admission: Position
    Admission-->>Buyer: 202 {ticketId, position}

    loop Poll until admitted
        Buyer->>NGINX: GET /queue/{ticketId}
        NGINX->>Admission: Check position
        Admission->>Redis: ZRANK + ZRANGE
        Redis-->>Admission: Position
        Admission-->>Buyer: WAITING or ADMITTED+token
    end

    Buyer->>NGINX: POST /v1/orders (token, idempotency-key)
    NGINX->>Orders: Create order
    Orders->>Orders: Validate token, idempotency
    Orders->>Orders DB: INSERT order PENDING
    Orders->>Outbox: INSERT ReserveInventory event
    Orders->>Kafka: Publish (transactional)
    Kafka->>Inventory: Consume ReserveInventory
    Inventory->>Inventory DB: UPDATE available-=1, reserved+=1
    Inventory->>Outbox: INSERT ReservationCreated
    Inventory->>Kafka: Publish
    Kafka->>Orders: Consume ReservationCreated
    Orders->>Orders DB: UPDATE RESERVED
    Orders->>Outbox: INSERT InitiatePayment
    Orders->>Kafka: Publish
    Kafka->>Payment: Consume InitiatePayment
    Payment->>Payment DB: INSERT payment PENDING
    Payment->>External: Call provider (simulated)
    Payment->>Payment DB: UPDATE outcome
    Payment->>Outbox: INSERT PaymentSucceeded/Failed
    Payment->>Kafka: Publish
    Kafka->>Orders: Consume PaymentSucceeded
    Orders->>Orders DB: UPDATE CONFIRMED
    Orders->>Outbox: INSERT CommitInventory
    Orders->>Kafka: Publish
    Kafka->>Inventory: Consume CommitInventory
    Inventory->>Inventory DB: UPDATE reserved-=1, sold+=1
    Inventory->>Outbox: INSERT ReservationCommitted
    Inventory->>Kafka: Publish
    Kafka->>Orders: Consume ReservationCommitted
    Orders->>Orders DB: Final CONFIRMED
```

---

## Saga State Machine

```mermaid
stateDiagram-v2
    [*] --> PENDING : Create order
    PENDING --> RESERVED : ReserveInventory succeeded
    PENDING --> CANCELLED : ReserveInventory failed
    RESERVED --> PAYMENT_PENDING : InitiatePayment
    PAYMENT_PENDING --> CONFIRMED : PaymentSucceeded
    PAYMENT_PENDING --> COMPENSATING : PaymentFailed/Timeout
    COMPENSATING --> CANCELLED : ReleaseInventory succeeded
    COMPENSATING --> STUCK : ReleaseInventory failed (alert)
    CONFIRMED --> [*]
    CANCELLED --> [*]
```

### Compensation Triggers
- Payment definitive failure → ReleaseInventory
- Payment timeout (reconciliation) → ReleaseInventory
- Inventory command timeout → ReleaseInventory
- Service crash during saga → Resume from outbox on restart

---

## Database Schema

### Inventory Service

```mermaid
erDiagram
    SALES ||--o{ RESERVATIONS : has
    SALES {
        uuid id PK
        varchar product
        timestamptz opens_at
        timestamptz closes_at
        int price_minor
        int total
        int available
        int reserved
        int sold
    }
    RESERVATIONS {
        uuid id PK
        uuid order_id UK
        uuid sale_id FK
        int quantity
        varchar status
        timestamptz expires_at
        timestamptz created_at
    }
```

**Invariant:** `available + reserved + sold = total` (enforced by CHECK constraint)

**Atomic Reservation:**
```sql
UPDATE sales
SET available = available - :qty, reserved = reserved + :qty
WHERE id = :saleId AND available >= :qty;
-- 0 rows affected → reject
```

### Orders Service

```mermaid
erDiagram
    ORDERS ||--o{ OUTBOX_EVENTS : produces
    ORDERS {
        uuid id PK
        varchar subject
        uuid sale_id
        varchar request_key UK
        int quantity
        int amount_minor
        varchar status
        int version
        timestamptz created_at
        timestamptz updated_at
    }
    OUTBOX_EVENTS {
        uuid event_id PK
        uuid aggregate_id
        varchar event_type
        text payload
        timestamptz created_at
        timestamptz published_at
        int attempt_count
    }
    IDEMPOTENCY_KEYS {
        uuid user_id
        varchar operation
        varchar key
        varchar request_hash
        uuid order_id
        timestamptz created_at
        PK(user_id, operation, key)
    }
    PROCESSED_EVENTS {
        varchar consumer_name
        uuid event_id
        timestamptz processed_at
        PK(consumer_name, event_id)
    }
```

### Payment Service

```mermaid
erDiagram
    PAYMENTS ||--o{ OUTBOX_EVENTS : produces
    PAYMENTS {
        uuid id PK
        uuid order_id UK
        int amount_minor
        varchar outcome
        boolean refunded
        timestamptz created_at
        timestamptz updated_at
    }
```

---

## Kafka Topics

```mermaid
flowchart LR
    subgraph Commands["Commands (Ordered per Aggregate)"]
        IC[inventory.commands.v1]
        PC[payment.commands.v1]
    end

    subgraph Events["Events (Ordered per Aggregate)"]
        IE[inventory.events.v1]
        PE[payment.events.v1]
        OE[order.events.v1]
    end

    subgraph DLT["Dead Letter"]
        ICDL[inventory.commands.dlt]
        PCDL[payment.commands.dlt]
        IEDL[inventory.events.dlt]
        PEDL[payment.events.dlt]
        OEDL[order.events.dlt]
    end

    Orders --> IC
    Orders --> PC
    Inventory --> IE
    Payment --> PE
    Orders --> OE
    IC -.-> ICDL
    PC -.-> PCDL
    IE -.-> IEDL
    PE -.-> PEDL
    OE -.-> OEDL
```

| Topic | Key | Partitions | Retention | Cleanup |
|-------|-----|------------|-----------|---------|
| inventory.commands.v1 | Order ID | 3 | 7 days | Delete |
| inventory.events.v1 | Order ID | 3 | 7 days | Delete |
| payment.commands.v1 | Order ID | 3 | 7 days | Delete |
| payment.events.v1 | Order ID | 3 | 7 days | Delete |
| order.events.v1 | Order ID | 3 | 7 days | Delete |
| *.dlt | Original key | 1 | 30 days | Delete |

---

## Rate Limiting Architecture

### Local (In-Process)

```mermaid
classDiagram
    class RateLimiter {
        <<interface>>
        +tryAcquire(key, permits) RateLimitDecision
    }
    class RateLimitPolicy {
        +capacity: int
        +window: Duration
    }
    class RateLimitDecision {
        +allowed: boolean
        +remaining: int
        +retryAfter: Duration?
        +reason: String
    }
    class NanoClock {
        <<interface>>
        +nanoTime() long
    }

    RateLimiter <|-- FixedWindowRateLimiter
    RateLimiter <|-- SlidingWindowLogRateLimiter
    RateLimiter <|-- SlidingWindowCounterRateLimiter
    RateLimiter <|-- TokenBucketRateLimiter
    RateLimiter <|-- LeakyBucketRateLimiter

    FixedWindowRateLimiter --> RateLimitPolicy
    FixedWindowRateLimiter --> NanoClock
    SlidingWindowLogRateLimiter --> RateLimitPolicy
    SlidingWindowLogRateLimiter --> NanoClock
    TokenBucketRateLimiter --> NanoClock
    LeakyBucketRateLimiter --> NanoClock
```

### Distributed (Redis + Lua)

```mermaid
sequenceDiagram
    participant Gateway
    participant Redis
    participant LuaScript

    Gateway->>Redis: EVALSHA script 1 key capacity refill now ttl
    Redis->>LuaScript: Execute atomically
    LuaScript->>LuaScript: GET key
    LuaScript->>LuaScript: Parse tokens, lastRefill
    LuaScript->>LuaScript: elapsed = now - lastRefill
    LuaScript->>LuaScript: tokens = min(capacity, tokens + elapsed * refill)
    alt tokens >= permits
        LuaScript->>LuaScript: tokens -= permits
        LuaScript->>LuaScript: SET key tokens,now EX ttl
        LuaScript-->>Redis: {allowed, remaining, retryAfter=0}
    else
        LuaScript->>LuaScript: retryAfter = (permits - tokens) / refill
        LuaScript->>LuaScript: SET key tokens,now EX ttl
        LuaScript-->>Redis: {allowed=false, remaining=0, retryAfter}
    end
    Redis-->>Gateway: Decision
```

### Hierarchical Policies

```mermaid
flowchart TD
    Request --> UserPolicy[User Limit]
    UserPolicy -->|Allow| IPPolicy[IP Limit]
    UserPolicy -->|Reject| Reject429[429 Too Many Requests]
    IPPolicy -->|Allow| RoutePolicy[Route Limit]
    IPPolicy -->|Reject| Reject429
    RoutePolicy -->|Allow| GlobalPolicy[Global Limit]
    RoutePolicy -->|Reject| Reject429
    GlobalPolicy -->|Allow| Proceed[Proceed to Service]
    GlobalPolicy -->|Reject| Reject429
```

**Conservative Debit:** Each tier debits its bucket even if downstream tier rejects. Prevents "token smuggling" but may over-count.

---

## Resilience Patterns

```mermaid
classDiagram
    class CircuitBreaker {
        +states: CLOSED, OPEN, HALF_OPEN
        +failureThreshold: int
        +waitDuration: Duration
        +permittedCallsInHalfOpen: int
    }
    class TimeLimiter {
        +timeout: Duration
        +cancelRunningFuture: boolean
    }
    class Bulkhead {
        +maxConcurrentCalls: int
        +maxWaitDuration: Duration
    }
    class AdaptiveRateController {
        +minRate: int
        +maxRate: int
        +decreaseFactor: double
        +increaseFactor: double
        +errorThreshold: double
        +latencyThreshold: Duration
    }

    AdmissionService --> CircuitBreaker
    AdmissionService --> TimeLimiter
    AdmissionService --> Bulkhead
    APIGateway --> AdaptiveRateController
```

### Failure Modes

| Scenario | Behavior |
|----------|----------|
| Rate exceeded | HTTP 429 + `Retry-After` |
| Redis down (admission/order) | Fail closed: HTTP 503 |
| Redis down (catalog reads) | Optional local fallback |
| Inventory DB down | HTTP 503 |
| Payment timeout | Saga compensation → ReleaseInventory |
| Payment success, response lost | Reconciliation finds charge, completes |
| Kafka broker down | Outbox queues locally, relay retries |
| Service crash | Resume from Kafka offset + outbox on restart |

---

## Deployment Architecture

### Docker Compose (Local)

```mermaid
flowchart TB
    subgraph Compose["docker compose"]
        direction TB
        NET[bridge network]

        subgraph Data["Data Layer"]
            RDB[(Redis)]
            KDB[(Kafka KRaft)]
            IDB[(Inventory PG)]
            ODB[(Orders PG)]
            PDB[(Payment PG)]
        end

        subgraph Services["Application Layer"]
            GW[Gateway]
            AD[Admission]
            OR[Orders]
            IV[Inventory ×2]
            PY[Payment]
        end

        subgraph Edge["Edge Layer"]
            NX[NGINX]
        end

        subgraph Observability["Observability (profile: metrics)"]
            PM[Prometheus]
            GF[Grafana]
            JA[Jaeger]
        end
    end

    NET --> Data
    NET --> Services
    NET --> Edge
    NET --> Observability
    Services --> Data
    Edge --> Services
    Observability --> Services
```

### Kubernetes (Optional)

```mermaid
flowchart TB
    subgraph K8s["Kubernetes Cluster"]
        subgraph Namespaces["flashflow"]
            subgraph DataLayer["Data Layer"]
                RSTS[Redis StatefulSet]
                KSTS[Kafka StatefulSet]
                ISTS[Inventory PG StatefulSet]
                OSTS[Orders PG StatefulSet]
                PSTS[Payment PG StatefulSet]
            end

            subgraph AppLayer["Application Layer"]
                GDEP[Gateway Deployment]
                ADEP[Admission Deployment]
                ODEP[Orders Deployment]
                IDEP[Inventory Deployment ×2]
                PDEP[Payment Deployment]
            end

            subgraph EdgeLayer["Edge Layer"]
                NDEP[NGINX Deployment]
                NSVC[NGINX Service :80]
            end

            subgraph Observability["Observability"]
                PMON[Prometheus Operator]
                GMON[Grafana Deployment]
            end
        end
    end

    NSVC --> GDEP
    GDEP --> DataLayer
    ADEP --> DataLayer
    ODEP --> DataLayer
    IDEP --> DataLayer
    PDEP --> DataLayer
```

---

## Key Invariants

1. **Inventory Conservation:** `available + reserved + sold = total` (always)
2. **Exactly-Once Reservations:** One reservation per order via idempotency key + PostgreSQL unique constraint
3. **Exactly-Once Payments:** One payment per order via idempotent callback + processed_events table
4. **Saga Completion:** Every PENDING order reaches CONFIRMED or CANCELLED
5. **Outbox Reliability:** Every state change produces an outbox event; relay publishes at-least-once; consumers deduplicate
6. **Rate Limit Accuracy:** Distributed limiter uses Redis server time; local limiter uses injectable NanoClock
7. **Queue Fairness:** FIFO admission via Redis sorted set (score = join timestamp)

---

## Technology Choices

| Layer | Technology | Rationale |
|-------|------------|-----------|
| Language | Java 21 | LTS, virtual threads, pattern matching |
| Build | Maven | Standard, reproducible, multi-module |
| Framework | Spring Boot 3.5 | Auto-configuration, actuator, Cloud Gateway |
| Gateway | Spring Cloud Gateway | Reactive, non-blocking, filter chain |
| Database | PostgreSQL 16 | ACID, row locks, JSONB, advisory locks |
| Cache/Queue | Redis 7 | Sorted sets, Lua atomicity, pub/sub |
| Messaging | Kafka KRaft | Log retention, ordering per partition, replay |
| Rate Limiting | FlashGuard (custom) | 5 algorithms, local + distributed, testable |
| Resilience | Resilience4j | Circuit breaker, bulkhead, time limiter |
| Metrics | Micrometer + Prometheus | Dimensional, multi-dimensional |
| Visualization | Grafana | Dashboards, alerting |
| Tracing | OpenTelemetry + Jaeger | Distributed tracing |
| Testing | JUnit 5, Testcontainers, Gatling, JMH | Unit, integration, load, microbenchmark |
| Scripts | Python 3 | Dev automation, load generation |