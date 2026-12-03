# FlashFlow — Distributed High-Concurrency Commerce Engine

> A hands-on Java, Spring Boot and distributed systems project designed to develop the backend engineering skills expected at the 3–4 years of experience level.

**Document version:** 1.0  
**Status:** Proposed architecture and implementation roadmap; no performance results have been measured yet.  
**Approach:** Learn the underlying mechanisms in pure Java, implement them, integrate with Spring Boot, then validate under realistic concurrency and failure conditions.

---

## 1. Project vision

FlashFlow simulates an online flash sale in which thousands of customers compete for limited inventory. The system must protect itself from traffic spikes, fairly admit customers, prevent overselling, process payments reliably and recover from partial failures.

The motivating scenario is 100,000 customers competing for 1,000 units of a product. This is a workload to simulate, not a claim about achieved scale.

### Why this project is worth building

Unlike a typical e-commerce CRUD application, FlashFlow focuses on infrastructure and correctness. It has two principal deliverables:

1. **FlashFlow Commerce Engine:** independently deployable services for admission, inventory, orders and simulated payments.
2. **FlashGuard:** a reusable, independently testable Java rate-limiting library and Spring Boot starter, with a distributed Redis implementation.

The project is particularly useful for a backend engineer who wants to deepen Java concurrency, Spring internals, microservices design, database transactions and production debugging. Its scope is deliberately more advanced than a basic shopping application.

### Non-goals

- Building a full retail website, shopping cart or recommendation engine.
- Integrating real payment credentials or processing real money.
- Starting with Kubernetes or dozens of services before correctness is established.
- Claiming production-grade scale or exactly-once delivery without evidence.
- Adding AI merely to make the project sound advanced.

## 2. Functional requirements

| ID | Requirement |
|---|---|
| FR-01 | Create a sale with a product, opening time, closing time and limited quantity. |
| FR-02 | Authenticate a user and apply configurable user, IP, route and global request limits. |
| FR-03 | Admit eligible users through a bounded virtual waiting room during traffic spikes. |
| FR-04 | Issue short-lived admission tokens scoped to a user and sale. |
| FR-05 | Create orders with an idempotency key and enforce one purchase per user per sale. |
| FR-06 | Reserve available inventory atomically; reject requests when stock is exhausted. |
| FR-07 | Simulate payment success, decline, timeout, delayed response and duplicate callback. |
| FR-08 | Confirm an order or safely release its reservation after a definitive payment failure. |
| FR-09 | Reconcile unknown payment outcomes and recover interrupted order workflows. |
| FR-10 | Publish durable business events and process duplicate deliveries safely. |
| FR-11 | Expose health, traffic, latency, queue depth and business correctness metrics. |
| FR-12 | Support administrator-configured traffic policies and optional adaptive throttling. |

## 3. Non-functional requirements and success criteria

| Property | Initial target / acceptance condition |
|---|---|
| Inventory correctness | Zero overselling in repeated multi-instance concurrency tests. |
| Payment correctness | At most one successful simulated charge per logical order. |
| Idempotency | Repeated identical requests return the same logical order; conflicting payloads are rejected. |
| Fairness | FIFO among successfully enqueued users, subject to eligibility, expiration and documented failure rules. |
| Backpressure | Bounded waiting queues and worker pools; overload is rejected explicitly. |
| Rate limiting | Distributed decisions remain atomic across gateway replicas while Redis is healthy. |
| Throughput | Stretch goal: 5,000 gateway requests/sec on documented hardware; measure accepted and rejected traffic separately. |
| Latency | Stretch goal: gateway-only p95 < 100 ms at a defined load; measure end-to-end order latency separately. |
| Scalability | Compare 1, 2 and 5 instances, including a hot-sale workload. |
| Recovery | Demonstrate service restart, event replay and payment reconciliation through integration tests. |
| Load | Start at 100 concurrent users, then 1,000 and 10,000+ if hardware permits. |

No throughput or latency target is a guaranteed outcome. Publish the machine specifications, configuration, workload, duration, error rate and measured results.

## 4. Technology stack

| Technology | Purpose |
|---|---|
| Java 21 LTS | Collections, records, generics, locks, atomics, executors, virtual threads and JVM profiling. |
| Spring Boot | Dependency injection, configuration, MVC, validation, transactions and Actuator. |
| Spring Cloud Gateway | Reactive API routing, authentication integration and admission filters. |
| Spring AOP | Annotation-driven limits on proxied application methods. |
| Redis + Lua | Atomic distributed limit decisions, admission queues and expiring tokens. |
| PostgreSQL | Authoritative inventory, orders, payments, deduplication and outbox records. |
| Apache Kafka | Asynchronous domain events, partitioning, consumer groups and replay. |
| Resilience4j | Circuit breakers, timeouts, retries and bulkheads where appropriate. |
| JUnit 5, Mockito, Testcontainers | Unit, integration, concurrency and failure-path tests. |
| JMH, Gatling | Algorithm microbenchmarks and end-to-end load tests. |
| Micrometer, Prometheus, Grafana | Application and business metrics. |
| OpenTelemetry, JFR | Distributed tracing and JVM performance diagnostics. |
| Maven, Docker Compose, GitHub Actions | Build, local infrastructure and CI. |
| Kubernetes (optional) | Replication, probes, resource limits and rolling deployments. |

Use a supported Spring Boot and Spring Cloud release combination compatible with Java 21. Pin compatible versions in the Maven parent BOM when initializing the repository. The design intentionally does not assert that any particular framework version is the latest.

## 5. High-level architecture

```mermaid
flowchart TD
    C[Client / Gatling] --> G[Spring Cloud Gateway]
    G --> R[(Redis: distributed rate limits)]
    G --> A[Admission Service]
    A --> RQ[(Redis: waiting room)]
    G --> O[Order Service / Saga orchestrator]
    O --> ODB[(Order DB + outbox)]
    O --> K[Kafka]
    K --> I[Inventory Service]
    I --> IDB[(Inventory DB + outbox)]
    I --> K
    K --> P[Payment Simulator Service]
    P --> PDB[(Payment DB + outbox)]
    P --> K
    K --> O
    K --> N[Notification Worker - optional]
    G -. metrics and traces .-> M[Observability]
    O -. metrics and traces .-> M
    I -. metrics and traces .-> M
    P -. metrics and traces .-> M
```

### Service boundaries

| Component | Responsibility | State ownership |
|---|---|---|
| Gateway | Authentication, request routing, edge rate limiting, correlation ID propagation | Redis rate-limit state; no business tables |
| Admission | FIFO queue, token issuance, admission capacity and expiration | Redis queue and token state |
| Order | Order API, order state machine, Saga orchestration | Order database |
| Inventory | Atomic stock reservations, commit and release | Inventory database |
| Payment | Simulated charge/refund, idempotency, payment outcome lookup | Payment database |
| Notification (optional) | Consume confirmed/cancelled events | Own delivery records if needed |

For local development, a single PostgreSQL container may host separate databases or schemas with separate credentials. Services must not directly read or write each other's tables. Redis is not the authoritative inventory store. Start with fewer deployed components if necessary, but keep module boundaries clear.

### Communication choices

- Gateway to services: HTTP REST.
- Order workflow: Kafka commands and domain events after the event-driven phase.
- Status queries: HTTP, returning the current durable order state.
- Payment reconciliation: asynchronous query/response or a bounded HTTP status request with a timeout.
- Business events: transactional outbox and at-least-once delivery.

Use blocking Spring MVC for database-oriented services initially. The gateway is reactive: do not perform blocking JDBC calls or blocking Redis calls on its event loop. Keep reactive and blocking adapters separate. Learn virtual threads in a controlled benchmark rather than assuming they increase database capacity.

## 6. Repository layout

```text
flashflow/
├── pom.xml                         # Maven parent and dependency management
├── README.md
├── flashguard-core/                # Pure Java; no Spring dependency
├── flashguard-redis/               # Redis implementation and Lua scripts
├── flashguard-spring-boot-autoconfigure/
├── flashguard-spring-boot-starter/
├── flashguard-gateway/             # Non-blocking gateway adapter
├── api-gateway/
├── admission-service/
├── order-service/
├── inventory-service/
├── payment-service/
├── notification-worker/            # Optional
├── event-contracts/                # Versioned event schemas, not shared entities
├── load-tests/
├── benchmarks/                    # JMH
├── infra/
│   ├── docker-compose.yml
│   ├── prometheus/
│   ├── grafana/
│   └── k8s/                       # Optional, later
├── docs/
│   ├── architecture.md
│   ├── adr/
│   ├── api/
│   ├── benchmarks/
│   └── incident-reports/
└── .github/workflows/ci.yml
```

Do not create every module on day one. Add modules as their learning phase begins. The project uses a monorepo to simplify learning and cross-module tests, while business services remain separately deployable.

## 7. FlashGuard: pure Java rate-limiting engine

### 7.1 Algorithms to implement

| Algorithm | Approach | Time / space considerations | Main limitation |
|---|---|---|---|
| Fixed window | Count requests in discrete time windows | O(1) state per key | Boundary bursts |
| Sliding window log | Store timestamps and evict expired entries | Amortized O(1) per decision with a deque; up to O(limit) state per key for accepted events | Higher memory use |
| Sliding window counter | Weight previous window count by elapsed fraction | O(1) state per key | Approximate decisions |
| Token bucket | Refill tokens over elapsed time; consume on acceptance | O(1) state per key | Allows configured bursts |
| Leaky bucket | Drain a bounded queue or meter at a fixed rate | O(queue capacity) for actual queueing; O(1) metering variant | Queueing latency or rejection |
| Adaptive limiter | Adjust a bounded admission rate from observed service signals | Depends on controller and metrics | Oscillation and noisy signals |

Implement fixed window, sliding window log and token bucket first. Sliding window counter and leaky bucket follow as comparisons. Adaptive control is an advanced extension.

### 7.2 Example core interface

```java
public interface RateLimiter {
    RateLimitDecision tryAcquire(String key, long permits);
}

public record RateLimitDecision(
        boolean allowed,
        long remainingPermits,
        java.time.Duration retryAfter
) {}

public enum Algorithm {
    FIXED_WINDOW,
    SLIDING_WINDOW_LOG,
    SLIDING_WINDOW_COUNTER,
    TOKEN_BUCKET,
    LEAKY_BUCKET
}
```

These are proposed contracts, not finished code. For a real queued leaky bucket, add a separate asynchronous admission interface; `tryAcquire` models immediate accept/reject metering.

### 7.3 Token bucket mathematics

Given capacity `C`, refill rate `r` tokens/second, current tokens `T` and elapsed time `dt`:

```text
T = min(C, T + r * dt)
if T >= requestedPermits:
    T = T - requestedPermits
    allow
else:
    reject and calculate retry-after
```

Example: capacity 10, refill rate 2 tokens/sec. A burst of 10 requests can pass immediately. With no other arrivals, five seconds later the bucket is full again.

Design details:

- Use a monotonic, injectable time source such as a `LongSupplier` backed by `System.nanoTime()` for local elapsed time.
- Prevent refill precision loss; use fixed-point arithmetic or a carefully documented fractional representation.
- Update both token balance and refill timestamp atomically. Independent atomics are insufficient for the combined invariant.
- Validate positive capacity, refill rate and permits. Treat a request larger than capacity as permanently inadmissible.
- Evict idle keys without racing with active updates. Bound key cardinality and measure memory usage.
- Avoid sleeping inside `tryAcquire`; return a decision and retry guidance.

### 7.4 Concurrency exercises

Build an intentionally unsafe version first and reproduce its failure using coordinated threads. Then implement the following versions and compare correctness and throughput:

| Implementation | Learning outcome |
|---|---|
| `synchronized` | Monitor, happens-before and contention |
| `ReentrantLock` | Explicit locking, try/finally, fairness trade-offs |
| `AtomicReference<BucketState>` | Immutable state, CAS loops and contention retries |
| `ConcurrentHashMap` | Safe publication, per-key state and atomic compute operations |
| Striped locks (optional) | Memory versus contention trade-off |

Use `LongAdder` for high-contention metrics, not exact admission decisions. Compare a single hot key with many independent keys. Use JMH warmups, forks and multiple thread counts. Consider jcstress as an optional advanced concurrency verification exercise.

### 7.5 Required tests

- Exactly capacity requests admitted at the same fake-clock time.
- Correct refill after partial and full intervals.
- Burst behavior versus sustained rate.
- 100 threads racing for a bucket with capacity 10: exactly 10 permits admitted without refill.
- Multi-key isolation, weighted permits, idle eviction and invalid configuration.
- Fixed-window boundary burst and sliding-window behavior.
- CAS and locking implementations satisfy the same deterministic test suite.

## 8. Distributed rate limiting with Redis

Local limits are not global: three JVMs each allowing 100 requests/sec may admit 300 requests/sec. Redis provides a shared decision point across replicas.

### Implementation design

- Redis key: `ff:rl:{scope-and-subject}:policy-version` (normalize and hash untrusted identifiers where appropriate).
- Store balance and last-refill timestamp together; apply TTL after each successful atomic update.
- Execute read, refill, decision, debit and write in one Lua script.
- Use Redis server time where supported by the chosen deployment; clamp negative elapsed time and document clock/failover limitations.
- Use integer/fixed-point values to reduce precision surprises.
- Load scripts and handle script-cache misses safely.
- When using Redis Cluster, a script touching multiple keys requires those keys to share a hash slot. Do not claim atomic multi-policy enforcement across arbitrary shards.

### Hierarchical policy enforcement

Apply user, IP, route and global limits. In the MVP, check policies in a documented sequence and accept that an earlier bucket can be debited even when a later policy rejects. This is conservative and may reduce effective throughput. A later single-slot atomic multi-policy implementation can address that where key placement permits, at the expense of potential hot spots.

Illustrative policy configuration (not measured capacity):

```yaml
flashguard:
  policies:
    create-order:
      algorithm: TOKEN_BUCKET
      capacity: 5
      refill-per-second: 1
      scope: USER
      backend: REDIS
      failure-mode: CLOSED
    catalog-read:
      algorithm: TOKEN_BUCKET
      capacity: 50
      refill-per-second: 20
      scope: USER
      backend: REDIS
      failure-mode: LOCAL_FALLBACK
```

### Failure handling

| Scenario | Decision |
|---|---|
| Rate exceeded | HTTP 429 and Retry-After when calculable |
| Redis unavailable for order/admission writes | Fail closed with HTTP 503; protect correctness and capacity |
| Redis unavailable for low-risk catalog reads | Optional bounded local fallback; explicitly weaker global enforcement |
| Redis failover loses recent state | Limits may temporarily weaken; business invariants still enforced in PostgreSQL |
| Hot key becomes bottleneck | Measure first; consider policy partitioning or hierarchical quota allocation |

Test multiple gateway replicas using Testcontainers, concurrent clients and fault injection. Record decision latency and Redis CPU usage.

## 9. Build a reusable Spring Boot starter

### Proposed annotation

```java
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface RateLimit {
    String policy();
    String key();
}
```

```java
@RateLimit(policy = "create-order", key = "#userId")
public OrderResponse createOrder(String userId, OrderRequest request) {
    return orderService.create(userId, request);
}
```

The user identity must originate from authenticated context, not an arbitrary request parameter. Enable Java parameter metadata or use indexed SpEL variables where needed. Keep the annotation policy-driven so limits can be changed without modifying every endpoint.

### Spring concepts to implement and understand

- `@ConfigurationProperties` with validation.
- `@AutoConfiguration` and `AutoConfiguration.imports` registration.
- Conditional bean creation and user-supplied bean overrides.
- AOP around advice, method metadata caching, trusted SpEL expressions and exception mapping.
- Strategy pattern for algorithms; factory/registry for selection; adapter pattern for backends.
- Bean lifecycle, dependency injection, thread safety of singleton beans and proxy behavior.
- `ApplicationContextRunner` tests for default configuration, disabled configuration and overrides.
- `MockMvc` tests for HTTP 429/503 behavior in servlet applications.

Spring AOP only intercepts calls through the appropriate proxy. Self-invocation and some final/private method cases bypass interception; write a test demonstrating this and structure code to avoid relying on it. Use a dedicated reactive Gateway filter for edge throttling; do not call a blocking AOP implementation on a reactive event loop. The starter and gateway adapter should share domain policy semantics, not necessarily the same execution model.

## 10. Virtual waiting room and admission control

### Flow

```mermaid
sequenceDiagram
    participant U as User
    participant G as Gateway
    participant A as Admission Service
    participant R as Redis
    U->>G: Join sale queue
    G->>A: Authenticated user and sale
    A->>R: Atomically deduplicate and enqueue
    A-->>U: Ticket and status URL
    U->>G: Poll ticket status
    A->>R: Admit next eligible tickets within quota
    A-->>U: Short-lived admission token
    U->>G: Create order with token
    G->>A: Validate/consume token atomically
    G-->>U: Forward eligible request to order service
```

### Data structures and algorithms

- Redis sorted set ordered by an atomically allocated sequence number (not just timestamps, which can tie).
- Per-user ticket index for idempotent queue joining.
- Bounded queue capacity and admission permits per interval.
- Short-lived opaque token with user ID, sale ID, expiry and redemption metadata stored server-side.
- Polling endpoint returns queue position and suggested polling delay; avoid pretending estimated wait time is exact.
- Repeated or expired tickets are handled explicitly. Clean stale entries with bounded background batches.

When redeeming a token, bind it to the logical order idempotency key so a lost HTTP response can be retried without requiring a new admission. Handle the crash window between token redemption and durable order creation by allowing retry with the same key within a documented grace period. Enforce the one-order rule in the database regardless of admission token behavior.

The admission controller regulates work entering the system, not final purchase success. FIFO queue admission does not guarantee FIFO payment completion, and an admitted user may encounter sold-out inventory.

## 11. Inventory service: prevent overselling

### Learning progression

1. Single JVM naive inventory decrement: demonstrate race condition.
2. `synchronized` and `ReentrantLock`: establish single-process correctness.
3. `AtomicInteger` CAS loop: implement conditional decrement, not unchecked `getAndDecrement()`.
4. Run two service instances and show why independent JVM locks do not coordinate shared stock.
5. Compare optimistic locking, pessimistic locking and conditional atomic SQL updates in PostgreSQL.
6. Select conditional atomic SQL as the initial authoritative implementation.

### Inventory data model

```sql
CREATE TABLE inventory (
    sale_id UUID PRIMARY KEY,
    total INT NOT NULL CHECK (total >= 0),
    available INT NOT NULL CHECK (available >= 0),
    reserved INT NOT NULL CHECK (reserved >= 0),
    sold INT NOT NULL CHECK (sold >= 0),
    CHECK (available + reserved + sold = total)
);

CREATE TABLE inventory_reservation (
    reservation_id UUID PRIMARY KEY,
    order_id UUID NOT NULL UNIQUE,
    sale_id UUID NOT NULL REFERENCES inventory(sale_id),
    quantity INT NOT NULL CHECK (quantity > 0),
    status VARCHAR(20) NOT NULL
        CHECK (status IN ('RESERVED', 'COMMITTED', 'RELEASED')),
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

### Atomic reservation

```sql
UPDATE inventory
SET available = available - :quantity,
    reserved = reserved + :quantity
WHERE sale_id = :saleId
  AND available >= :quantity;
```

Require a positive quantity. If the update affects zero rows, reject the reservation. Create the reservation row and its outbox event in the same database transaction as the stock update. Deduplicate by `order_id` and roll back all stock changes on a duplicate race; read the original reservation in a fresh transaction as necessary. For commit/release, atomically transition only a `RESERVED` reservation and update the counters in the same transaction. Duplicate commands must not adjust counters twice.

### Invariants

```text
available >= 0
reserved >= 0
sold >= 0
available + reserved + sold == total
one reservation per logical order
COMMITTED and RELEASED are mutually exclusive terminal states
```

Test 100 customers racing for one unit and 10,000 customers racing for 1,000 units across multiple instances. Validate database counters against reservation records after each test. Expiration alone must not release a reservation while a payment outcome remains unknown; follow the Saga reconciliation protocol.

## 12. Order service and distributed transactions

### Order state machine

```mermaid
stateDiagram-v2
    [*] --> PENDING
    PENDING --> RESERVED: InventoryReserved
    PENDING --> CANCELLED: InventoryRejected
    RESERVED --> PAYMENT_PENDING
    PAYMENT_PENDING --> CONFIRMING: PaymentSucceeded
    PAYMENT_PENDING --> COMPENSATING: PaymentFailed
    PAYMENT_PENDING --> RECONCILING: Timeout / unknown
    RECONCILING --> CONFIRMING: Verified success
    RECONCILING --> COMPENSATING: Verified no charge
    CONFIRMING --> CONFIRMED: InventoryCommitted
    COMPENSATING --> CANCELLED: InventoryReleased
    CONFIRMED --> [*]
    CANCELLED --> [*]
```

Use an orchestrated Saga: the order service owns the durable workflow and issues commands to inventory and payment services. This is easier to reason about and debug than relying on unconstrained choreography for the initial implementation.

### Normal workflow

1. Validate request and persist `PENDING` order, idempotency metadata and `ReserveInventory` outbox command atomically.
2. Inventory reserves stock and publishes `InventoryReserved`, or publishes `InventoryRejected`.
3. Order service advances the state and emits `InitiatePayment`.
4. Payment simulator charges idempotently and publishes a definitive outcome.
5. On success, order requests inventory commit and marks `CONFIRMED` only after `InventoryCommitted`.
6. On definitive failure, request inventory release and mark `CANCELLED` only after `InventoryReleased`.
7. On unknown outcome, enter `RECONCILING`, keep the reservation and resolve via status lookup or replay.

If a charge succeeds after an order is terminally cancelled due to an unexpected inconsistency, use a separately tracked idempotent refund workflow and alert on the incident. Do not silently confirm a released reservation. Use guarded state transitions and a periodic recovery worker. Escalate persistent unknown outcomes rather than holding inventory forever without visibility.

### Idempotency API design

- `Idempotency-Key` is scoped to the authenticated user and operation/sale.
- Store a canonical request hash alongside the original logical order ID.
- Same key and same request: return existing order status.
- Same key and different request: HTTP 409 Conflict.
- Enforce one purchase per user per sale with a database unique constraint. The MVP intentionally treats a failed order as consuming that one order attempt; supporting new attempts after cancellation is a later explicit business-rule change.
- Use stable payment attempt keys and a unique constraint on successful charge identity.

### Proposed order tables

```text
orders(id, user_id, sale_id, quantity, amount_minor, currency,
       status, version, created_at, updated_at)
  UNIQUE(user_id, sale_id)

idempotency_keys(user_id, operation, key, request_hash, order_id, created_at)
  UNIQUE(user_id, operation, key)

saga_state(order_id, current_step, deadline, retry_count, last_error, version)

outbox_events(event_id, aggregate_id, event_type, payload, created_at,
              published_at, attempt_count)

processed_events(consumer_name, event_id, processed_at)
  PRIMARY KEY(consumer_name, event_id)
```

Use integer minor units or `BigDecimal` with an explicit currency and rounding policy for money, never binary floating-point. Add indexes for state/deadline recovery scans and unpublished outbox events. Use Flyway migrations.

## 13. Kafka, transactional outbox and event processing

### Event contract example

```json
{
  "eventId": "uuid",
  "eventType": "InventoryReserved",
  "schemaVersion": 1,
  "aggregateId": "order-uuid",
  "correlationId": "saga-uuid",
  "causationId": "command-uuid",
  "occurredAt": "2026-01-01T12:00:00Z",
  "payload": {
    "saleId": "sale-uuid",
    "reservationId": "reservation-uuid",
    "quantity": 1
  }
}
```

### Topics

| Topic | Key | Purpose |
|---|---|---|
| `inventory.commands.v1` | Order ID | Reserve, commit and release |
| `inventory.events.v1` | Order ID | Reservation outcomes |
| `payment.commands.v1` | Order ID | Initiate charge, query status, refund |
| `payment.events.v1` | Order ID | Payment outcomes |
| `order.events.v1` | Order ID | Order lifecycle events |
| `*.dlt` | Original key | Inspect messages that require intervention |

Kafka ordering is per partition, not across topics. Use state transition guards for delayed and out-of-order events. Inventory correctness across different orders comes from PostgreSQL, not from Kafka ordering.

### Outbox implementation

- Persist state change and outbox record in the same transaction.
- A relay polls unpublished rows in bounded batches and publishes to Kafka.
- For an MVP, use one relay per service. For multiple relays, implement safe row claiming (e.g. lease-based claiming or `FOR UPDATE SKIP LOCKED` with appropriate transaction boundaries).
- Mark published only after broker acknowledgement. A crash after publish but before marking can cause duplicates; this is expected.
- Each consumer records processed event ID in the same transaction as its business side effects, then acknowledges the Kafka offset after commit.
- Apply bounded retries and route poison messages to a DLT with error context. Provide a controlled replay procedure; a DLT entry is not a completed Saga.

Do not claim that Kafka exactly-once features make external database writes or payments exactly-once. The project provides at-least-once delivery with idempotent business effects.

## 14. REST API contracts

| Method | Endpoint | Purpose | Main response |
|---|---|---|---|
| POST | `/v1/admin/sales` | Create sale (admin) | 201 |
| GET | `/v1/sales/{saleId}` | Sale details | 200 |
| POST | `/v1/sales/{saleId}/queue` | Join queue | 202 |
| GET | `/v1/sales/{saleId}/queue/{ticketId}` | Queue position/admission status | 200 |
| POST | `/v1/orders` | Create idempotent order | 202 |
| GET | `/v1/orders/{orderId}` | Get durable order status | 200 |
| GET | `/actuator/health` | Service health | 200/503 |
| GET | `/actuator/prometheus` | Scrape internal metrics | 200 |

Example order request:

```http
POST /v1/orders
Authorization: Bearer <jwt>
Idempotency-Key: 42f7b0e4-example
X-Admission-Token: <opaque-token>
Content-Type: application/json

{"saleId":"sale-uuid","quantity":1}
```

```json
{
  "orderId": "order-uuid",
  "status": "PENDING",
  "statusUrl": "/v1/orders/order-uuid"
}
```

Use 400 for malformed input, 401/403 for auth failures, 404 for unknown/unauthorized resources as appropriate, 409 for conflicting request/state, 429 for rate limiting, and 503 for unavailable dependencies or capacity failures. Define consistent RFC 9457-style problem responses with machine-readable error codes and correlation IDs. Check order and ticket ownership on every query.

## 15. Resilience, security and adaptive throttling

### Resilience patterns

| Pattern | Application | Avoid |
|---|---|---|
| Timeout | Bound downstream calls | Waiting indefinitely |
| Retry | Retry transient, idempotent operations with exponential backoff and jitter | Retrying every 4xx or multiplying retries across layers |
| Circuit breaker | Stop calling a failing dependency temporarily | Treating business rejections as dependency errors |
| Bulkhead | Isolate worker pools and concurrent downstream work | Unbounded executors |
| Backpressure | Limit admission and in-flight work | Unlimited queue growth |
| Reconciliation | Resolve uncertain payments and stuck Sagas | Releasing stock based solely on a timeout |

Set a coherent timeout budget across calls. Use a bounded `ThreadPoolExecutor`, explicit rejection policy and meaningful pool metrics. Demonstrate how an unbounded queue hides overload and how connection pool saturation limits throughput even with virtual threads.

### Security

- Use Spring Security resource server with JWT validation; local development can use a test issuer or development-only signed tokens.
- Enforce user identity, admin roles and resource ownership at services as well as the gateway where appropriate.
- Trust forwarded IP headers only from configured proxies; IP limiting alone is insufficient and may penalize shared networks.
- Validate admission tokens, request sizes and quantity bounds.
- Protect internal endpoints and metrics; store secrets in environment variables or a secret manager, never source control.
- Avoid high-cardinality user IDs in metric labels and sensitive data in logs.

### Adaptive limiter (advanced)

Implement a simple additive-increase/multiplicative-decrease controller, rather than immediately using a complex ML model.

Illustrative policy, to be tuned by experiment:

```text
Every 10 seconds, if enough samples exist:
  if p95 downstream latency > 250 ms OR error rate > 2%:
      limit = max(minLimit, floor(limit * 0.8))
  else if latency < 150 ms AND error rate < 0.5%
          for 3 consecutive intervals AND demand is sufficient:
      limit = min(maxLimit, limit + 50 requests/sec)
  else:
      keep current limit
```

Use downstream dependency errors rather than counting the limiter's own 429 responses as a reason to reduce capacity. Set smoothing, hysteresis, minimum sample counts, cooldown, hard bounds and a manual override. Run one elected controller or use versioned atomic policy updates so independent instances do not fight each other. Measure oscillations, recovery time, p95 and rejected traffic versus static limits. Start with a deterministic load step and simulated slow dependency.

## 16. Java and Spring learning matrix

| Topic | Where to implement | Evidence to produce |
|---|---|---|
| Collections and complexity | Rate limiter deque, concurrent maps, queue structures | Explain memory/time complexity and key eviction |
| Generics, records, immutability | Core decisions, policy types, CAS state | Unit tests and API design |
| Java Memory Model | Shared token bucket and unsafe inventory experiments | Reproduce race; explain happens-before |
| Locks, CAS, atomics | Algorithm implementations | JMH results across contention levels |
| Executors and futures | Recovery jobs, parallel calls experiment | Bounded queue and timeout tests |
| Virtual threads | Blocking service load experiment | Compare thread count, CPU, p95 and DB saturation |
| JVM and GC | High key-cardinality or allocation workloads | JFR recording and diagnosis |
| Spring DI and lifecycle | Starter and auto-configured beans | Context tests and override demo |
| AOP and proxies | Annotation-driven limits | Self-invocation failure test |
| Spring transactions | Inventory/outbox/consumer updates | Rollback tests and isolation explanation |
| Spring MVC vs WebFlux | Service APIs vs gateway | Demonstrate blocking vs non-blocking boundaries |
| JPA/SQL and indexes | Order and inventory persistence | Query plans, lock wait and indexing notes |
| Distributed systems | Saga, Kafka, Redis and idempotency | Failure/recovery integration tests |
| Design patterns | Strategy, adapter, state machine, outbox | ADRs explaining alternatives and trade-offs |

## 17. Testing and performance engineering

### Test strategy

- Unit: fake clock, algorithms, state transitions, validation and exception mapping.
- Integration: real Redis, PostgreSQL and Kafka via Testcontainers; avoid mocking database locking or Kafka replay semantics.
- Contract: event schema compatibility, HTTP response behavior and idempotency contracts.
- Concurrency: barriers/latches to coordinate competing requests, bounded test deadlines and invariant assertions.
- End-to-end: Compose environment with multiple service instances and payment fault scenarios.
- Performance: JMH for pure Java; Gatling for HTTP throughput, p50/p95/p99, failures and accepted/rejected traffic.

### Required failure experiments

| Experiment | Expected observation |
|---|---|
| 100 threads, one unit | Only one reservation succeeds |
| Duplicate order requests | One logical order and one reservation |
| Duplicate Kafka event | One business effect |
| Order service crashes after DB commit | Outbox publishes on recovery |
| Relay crashes after Kafka publish | Duplicate event is harmless |
| Consumer crashes after DB commit before offset acknowledgement | Replay is deduplicated |
| Payment succeeds but response is lost | Reconciliation finds the charge; no duplicate charge |
| Payment definitively fails | Reservation is released once |
| Late/out-of-order events | Guarded transitions protect terminal state |
| Redis outage | Configured 503/fallback behavior, no inventory corruption |
| Slow payment service | Bounded in-flight work and controlled recovery |
| Multiple gateway replicas | Shared distributed rate limit behaves as specified |
| Queue full | Explicit rejection; memory remains bounded |
| Hot sale under load | Measure row-lock contention and throughput limits |

### Benchmark report template

```text
Experiment:
Commit / environment:
CPU / RAM / OS / JVM / heap:
Service replicas and connection pools:
Workload (arrival model, users, duration, key distribution):
Warmup / measurement duration / repetitions:
Offered requests/sec:
Accepted requests/sec:
429 / 503 / other errors:
p50 / p95 / p99 latency (separate accepted and rejected):
CPU / heap / GC / DB locks / Redis latency:
Business invariants after test:
Conclusion and trade-offs:
```

Use an open-arrival-rate workload as well as closed concurrent users to observe overload honestly. Fast HTTP 429 responses can inflate overall throughput and hide order latency; report them separately. Compare baseline and optimized configurations using the same workload. Start with small workloads on a laptop and scale only after correctness tests pass.

## 18. Observability and debugging

Expose metrics via Micrometer and Actuator, then create dashboards for:

| Dashboard area | Example measurements |
|---|---|
| Gateway | Offered/accepted/rejected rate, HTTP status, p95/p99, Redis decision time |
| Rate limiter | Algorithm, scope, decision reason, active key estimate |
| Admission | Queue depth, oldest ticket age, admissions, expired tickets |
| Order | Orders by state, Saga age, stuck workflows, end-to-end confirmation latency |
| Inventory | Reservation/commit/release counts, available stock, invariant violations |
| Payment | Success, decline, timeout, unknown outcome, duplicate charge attempts |
| Kafka | Consumer lag, processing time, retry/DLT counts, outbox backlog age |
| JVM | Heap, GC, threads, executor utilization, CPU |
| Database | Pool wait, active connections, lock waits, transaction duration |

Propagate correlation IDs and tracing context through HTTP and Kafka headers. Use structured logging with order/event IDs in logs rather than metric labels. Create an alert for any invariant violation, prolonged outbox backlog or stuck Saga. Inspect JFR for lock contention and allocation hot spots; inspect SQL plans and lock views when inventory throughput stalls.

## 19. Development roadmap — build in this order

The following eight phases are roughly eight weeks of part-time work, not a deadline. Finish the exit criteria before moving on. Weeks 1–5 establish the MVP; later phases deepen production engineering.

### Phase 1 — Core Java algorithms (week 1)

- [ ] Initialize Git and Maven parent, Java 21, `flashguard-core` and JUnit.
- [ ] Define `RateLimiter`, decision record, configuration and injectable time source.
- [ ] Implement and test fixed window.
- [ ] Implement sliding window log using a deque.
- [ ] Implement naive token bucket and reproduce a race condition.
- [ ] Fix with `synchronized`, then implement `ReentrantLock` and CAS variants.
- [ ] Add concurrent tests, key isolation and idle-state eviction design.
- [ ] Add JMH comparison of lock implementations under hot-key and multi-key workloads.

**Exit criteria:** Deterministic tests pass; explain token bucket mathematics, Java memory visibility, CAS and why the unsafe implementation fails.

### Phase 2 — Redis and Spring Boot starter (week 2)

- [ ] Add Redis Lua token bucket and Testcontainers tests.
- [ ] Test multiple independent clients hitting the same shared bucket.
- [ ] Create configuration properties, auto-configuration and algorithm registry.
- [ ] Implement annotation and AOP interceptor with SpEL key resolution.
- [ ] Add a sample REST endpoint; demonstrate 429 and Retry-After.
- [ ] Test bean overrides, disabled configuration, proxy limitations and Redis outage behavior.
- [ ] Document how another Spring Boot project can consume the starter.

**Exit criteria:** An independent demo application imports the starter and obtains correct local/distributed behavior through configuration.

### Phase 3 — Business service foundation (week 3)

- [ ] Create gateway, order, inventory and payment modules.
- [ ] Configure PostgreSQL ownership, Flyway and Docker Compose.
- [ ] Implement sale and order APIs, JWT validation and ownership checks.
- [ ] Implement guarded atomic SQL reservations, commit and release.
- [ ] Implement payment simulator with stable idempotency keys.
- [ ] Compare local Java locks versus database correctness across instances.
- [ ] Add reactive gateway adapter and shared Redis limits.

**Exit criteria:** Services run locally; multi-instance inventory tests prove zero overselling. Temporary synchronous workflow may be used while learning, then replaced in Phase 5.

### Phase 4 — Admission and concurrency (week 4)

- [ ] Implement FIFO bounded queue with Redis sorted set and atomic sequence.
- [ ] Add duplicate-join prevention and expiring admission tokens.
- [ ] Bind token redemption to logical order idempotency.
- [ ] Implement controlled admission, polling and queue cleanup.
- [ ] Add bounded executors, pool metrics and overload tests.
- [ ] Compare optimistic and pessimistic inventory locking with conditional updates.

**Exit criteria:** Queue is bounded, duplicate tickets do not appear, admitted traffic is controlled and concurrent orders remain correct.

### Phase 5 — Kafka, Saga and recovery (week 5)

- [ ] Add versioned events, Kafka topics and consumer groups.
- [ ] Implement transactional outbox and relay.
- [ ] Implement order Saga state machine and guarded transitions.
- [ ] Add consumer deduplication, offset commit handling and DLT.
- [ ] Implement definitive payment failure, unknown outcome and reconciliation.
- [ ] Test duplicate delivery and crash windows.

**Exit criteria:** Full asynchronous order workflow works and recovers from duplicate events, lost payment responses and service restarts without breaking business invariants.

### Phase 6 — Resilience and advanced rate limiting (week 6)

- [ ] Configure timeouts, bounded retries, circuit breakers and bulkheads.
- [ ] Add sliding window counter and leaky bucket comparison.
- [ ] Implement hierarchical policies with documented atomicity trade-offs.
- [ ] Implement adaptive rate controller with hard bounds and safe fallback.
- [ ] Inject dependency latency and failure; compare static versus adaptive control.

**Exit criteria:** The system remains bounded during overload, and adaptive behavior is supported by measured evidence rather than assumptions.

### Phase 7 — Performance engineering (week 7)

- [ ] Add Gatling scenarios: hot sale, burst, sustained arrivals and mixed traffic.
- [ ] Benchmark 1, 2 and 5 gateway replicas where hardware allows.
- [ ] Add Prometheus and Grafana dashboards.
- [ ] Capture JFR, analyze thread/heap behavior and compare virtual threads with platform threads.
- [ ] Inspect SQL query plans, lock waits and connection pool limits.
- [ ] Publish reproducible benchmark results and one performance incident report.

**Exit criteria:** Explain bottlenecks using measured data; publish test environment, results and limitations.

### Phase 8 — Deployment and portfolio polish (week 8)

- [ ] Create reproducible Docker Compose startup and teardown commands.
- [ ] Add CI for build, unit tests and integration tests.
- [ ] Optionally deploy to local Kubernetes with readiness/liveness probes and resource limits.
- [ ] Add architecture diagram, ADRs, API examples, screenshots and benchmark reports to README.
- [ ] Record a short demo of rate limiting, concurrent inventory and crash recovery.
- [ ] Prepare interview explanations and truthful resume bullets.

**Exit criteria:** A reviewer can clone, build, run and verify the project without undocumented manual steps.

## 20. Interview preparation checklist

Be able to explain these questions from your own implementation, not memorized answers.

| Question | Demonstration to prepare |
|---|---|
| Why is token bucket better for bursty traffic? | Compare fixed-window boundary bursts and token refill. |
| Is `ConcurrentHashMap` enough to make a compound operation thread-safe? | Reproduce a race and show atomic per-key updates. |
| What is the difference between `volatile`, locking and CAS? | Explain visibility, atomicity and immutable bucket state. |
| Why does `synchronized` fail across service instances? | Show two JVMs competing for the same inventory row. |
| How does Redis Lua provide atomic rate-limiting decisions? | Explain script execution, key expiry, failover and cluster slots. |
| How does Spring Boot auto-configuration work? | Show a starter imported by an independent demo application. |
| Why can self-invocation bypass Spring AOP? | Demonstrate an intercepted versus internal method call. |
| What happens when a Spring transaction rolls back? | Show stock, reservation and outbox rolling back together. |
| How do you prevent duplicate payment? | Show idempotent payment processing and replay tests. |
| Why Saga instead of a global transaction? | Explain eventual consistency and compensation. |
| What if a payment succeeds but a timeout occurs? | Show the reconciliation path and retained reservation. |
| Can Kafka guarantee end-to-end exactly-once processing? | Explain transactional outbox and consumer deduplication. |
| How do you prevent cascading failures? | Demonstrate timeouts, bulkheads and adaptive limits. |
| What happens to throughput when you add replicas? | Compare measurements and identify shared bottlenecks. |
| How do virtual threads differ from platform threads? | Show measured thread and connection-pool behavior. |
| How do you debug p99 latency? | Trace a slow request, inspect JFR and database lock waits. |

## 21. GitHub and resume presentation

### README sections

1. Real-world problem and explicit correctness guarantees.
2. Quick start and minimal architecture diagram.
3. Rate-limiting algorithm comparison and starter usage.
4. Concurrent inventory and distributed transaction demonstrations.
5. Actual benchmarks, dashboards and failure tests.
6. Architecture decisions, known limitations and future improvements.

### Architecture decision records (ADRs)

Create a short record of context, options, selected approach, rationale and consequences for each decision:

- ADR-001: Token bucket versus sliding window.
- ADR-002: Redis distributed limits and outage behavior.
- ADR-003: PostgreSQL as authoritative inventory store.
- ADR-004: Orchestrated Saga versus choreography.
- ADR-005: Transactional outbox versus direct dual writes.
- ADR-006: MVC business services and reactive gateway.
- ADR-007: FIFO admission, token redemption and retries.
- ADR-008: Adaptive rate controller and stability.

### Resume bullet templates — use only after implementation

- Designed and implemented a distributed flash-sale backend using Java 21, Spring Boot, Kafka, PostgreSQL and Redis, maintaining zero overselling across **[measured concurrent workload]**.
- Developed a reusable Spring Boot rate-limiting starter with **[implemented algorithms]**, annotation-driven policy configuration, thread-safe Java implementations and atomic distributed Redis decisions.
- Implemented Saga orchestration, transactional outbox and idempotent consumers, verifying recovery from duplicate events and simulated payment timeouts.
- Benchmarked **[measured throughput]** at **[measured p95 latency]**, diagnosed bottlenecks using JFR and application metrics, and documented **[actual improvement]** under a reproducible workload.

Never report placeholder metrics as achieved results. Keep benchmark scripts and raw evidence in the repository.

## 22. Start here: first coding session

**Do not start by generating all microservices.** The first milestone is a fully tested, framework-independent Java fixed-window rate limiter.

```bash
mkdir flashflow
cd flashflow
git init
java -version
mvn -version
```

Create a Maven parent POM with Java release 21, JUnit 5 test dependencies and the `flashguard-core` module. Use a Maven Wrapper when the project is initialized. Proposed first source files:

```text
flashguard-core/src/main/java/io/flashflow/flashguard/
├── RateLimiter.java
├── RateLimitDecision.java
├── RateLimitPolicy.java
├── time/NanoClock.java
└── algorithm/FixedWindowRateLimiter.java

flashguard-core/src/test/java/io/flashflow/flashguard/
├── algorithm/FixedWindowRateLimiterTest.java
├── algorithm/FixedWindowConcurrencyTest.java
└── time/FakeNanoClock.java
```

First implement a deliberately simple single-threaded counter. Use a fake clock and tests for initial capacity, exhaustion, reset and invalid permits. Then introduce a concurrent test with `CountDownLatch`, demonstrate why a naive read-modify-write sequence is unsafe, and repair it. Only after passing those tests should you implement the token bucket.

After each session, record:

- What was implemented and why.
- Which Java or Spring concept was learned.
- A failure reproduced and its root cause.
- How the fix was verified.
- What should be implemented next.

## 23. Definition of done

- [ ] Core library independently usable without Spring.
- [ ] Starter independently demonstrated in another application.
- [ ] Local and distributed rate limits verified under concurrency.
- [ ] Admission queue bounded and duplicate-safe.
- [ ] Inventory and payment invariants validated across service instances.
- [ ] Kafka replay, outbox recovery and payment reconciliation demonstrated.
- [ ] Tests and CI reproducible on documented infrastructure.
- [ ] Performance claims backed by measured evidence.
- [ ] Architecture decisions and limitations documented.
- [ ] README makes the engineering work easy for recruiters and interviewers to verify.

**Guiding principle:** Build fewer components deeply rather than many superficially. Every algorithm, library and infrastructure choice should have a corresponding problem, test and explanation.
