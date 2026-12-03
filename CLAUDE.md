# FlashFlow — CLAUDE.md

> Project context for Claude Code. This file documents the codebase, conventions, and development workflow.

---

## Project Overview

**FlashFlow** is a learning project for building a distributed flash-sale engine that protects limited inventory under concurrent demand. The first milestone is FlashGuard's framework-independent fixed-window rate limiter.

**Current Phase:** Phase 1 of 8 — Core Java algorithms (fixed-window implemented, sliding-window & token bucket in progress)

**Stack:** Java 21, Spring Boot, Spring Cloud Gateway, Redis + Lua, PostgreSQL, Kafka, Maven, Docker Compose

---

## Repository Structure

```
flashflow/
├── pom.xml                              # Maven parent and dependency management
├── README.md                            # Project overview, quick start, architecture
├── FlashFlow_Development_Guide.md       # Full roadmap, algorithms, APIs, testing strategy
├── CLAUDE.md                            # This file
├── flashguard-core/                     # Pure Java; no Spring dependency
├── flashguard-redis/                    # Redis implementation and Lua scripts
├── flashguard-spring-boot-autoconfigure/
├── flashguard-spring-boot-starter/
├── flashguard-gateway/                  # Non-blocking gateway adapter
├── api-gateway/
├── admission-service/
├── order-service/
├── inventory-service/
├── payment-service/
├── notification-worker/                 # Optional
├── event-contracts/                     # Versioned event schemas, not shared entities
├── load-tests/
├── benchmarks/                          # JMH
├── infra/
│   ├── docker-compose.yml
│   ├── prometheus/
│   ├── grafana/
│   └── k8s/                             # Optional, later
├── docs/
│   ├── architecture.md
│   ├── adr/                             # Architecture Decision Records (ADR-001–008)
│   ├── api/
│   ├── benchmarks/
│   └── incident-reports/
└── .github/workflows/ci.yml
```

> **Note:** Not all modules exist yet. Add modules as their learning phase begins (see Development Guide §19).

---

## Key Documentation

| File | Purpose |
|------|---------|
| `README.md` | Quick start, architecture diagram, badges, status |
| `FlashFlow_Development_Guide.md` | Detailed roadmap, algorithms, interfaces, test strategy, interview prep |
| `docs/adr/` | ADR-001 through ADR-008 (to be created) |

---

## Development Workflow

### Build & Test

```bash
# Requires JDK 21; set JAVA_HOME accordingly
./mvnw test           # Run all tests
./mvnw verify         # Run tests + integration tests (when Testcontainers added)
./mvnw clean install  # Build all modules
```

On Windows: `mvnw.cmd test`

### Current Milestone (Phase 1)

**Goal:** Fully tested, framework-independent Java fixed-window rate limiter.

**Proposed first source files:**
```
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

**Implementation order:**
1. Deliberately simple single-threaded counter + fake clock tests (capacity, exhaustion, reset, invalid permits)
2. Concurrent test with `CountDownLatch` — demonstrate naive read-modify-write race
3. Repair with `ConcurrentHashMap.compute` (atomic per-key update)
4. Implement sliding window log, then token bucket
5. Add JMH comparison of lock implementations

---

## Code Conventions

### Java

- **Records** for immutable data (e.g., `RateLimitDecision`)
- **Interfaces** for algorithms (`RateLimiter`, `Algorithm`)
- **Injectable time source** (`LongSupplier` / `NanoClock`) for testability
- **Validation** in constructors/factories (positive capacity, refill rate, permits)
- **No blocking in `tryAcquire`** — return decision + retry guidance

### Concurrency

| Approach | When to use |
|----------|-------------|
| `ConcurrentHashMap.compute` | Per-key atomic read-modify-write (current fixed-window) |
| `AtomicReference<State>` + CAS | Immutable state snapshots (token bucket variants) |
| `ReentrantLock` | Explicit locking, fairness control |
| `synchronized` | Simple monitor, learning baseline |

- Use `LongAdder` for high-contention **metrics**, not admission decisions
- Bound key cardinality; design idle eviction (future work)

### Testing

- **Fake clock** (`FakeNanoClock`) for deterministic time control
- **Coordinated threads** (`CountDownLatch`, `CyclicBarrier`) for race reproduction
- **Invariant assertions** after concurrent tests (e.g., exactly 10 permits admitted)
- **JMH** for microbenchmarks: warmups, forks, multiple thread counts

### Spring (when starter work begins)

- `@ConfigurationProperties` with validation
- `@AutoConfiguration` + `AutoConfiguration.imports`
- Conditional beans, user overrides
- AOP around advice + SpEL key resolution
- **Self-invocation bypasses AOP** — write a test demonstrating this
- Reactive gateway filter for edge throttling (non-blocking)

---

## Algorithms Reference

### Fixed Window (Implemented)
- Count requests in discrete windows aligned to limiter creation
- `ConcurrentHashMap.compute` per key: read clock, reset window if needed, debit budget
- **Boundary burst:** adjacent windows admit 2× capacity in short burst
- State: one entry per observed key (bounded key sets assumed)

### Sliding Window Log (Next)
- Store timestamps + weights per accepted call in deque
- Per-key monitor serializes expiration, admission, retry calc
- Amortized O(1) per admission; retry scan can be O(active entries)
- Evict expired entries on key access

### Token Bucket (Planned)
```
T = min(C, T + r * dt)
if T >= permits: T -= permits; allow
else: reject + retry-after
```
- Monotonic injectable clock (`System.nanoTime()`)
- Fixed-point arithmetic for refill precision
- Atomic update of (tokens, lastRefillNs)
- Request > capacity → permanently inadmissible

---

## Distributed Rate Limiting (Redis)

- **Key format:** `ff:rl:{scope-and-subject}:policy-version`
  - Example: `ff:rl:user:123:create-order:v1`
- **Atomic Lua script:** read, refill, decide, debit, write + TTL refresh
- **Redis server time** where supported; clamp negative elapsed
- **Integer/fixed-point** values
- **Cluster:** scripts touching multiple keys → same hash slot

### Hierarchical Policies (MVP)
- Check user → IP → route → global in sequence
- Earlier bucket may debit even if later rejects (conservative)
- Single-slot atomic multi-policy: future optimization

### Failure Modes
| Scenario | Behavior |
|----------|----------|
| Rate exceeded | HTTP 429 + `Retry-After` |
| Redis down (order/admission) | Fail closed: HTTP 503 |
| Redis down (catalog reads) | Optional local fallback (weaker) |
| Failover loses state | Limits temporarily weaken; PostgreSQL enforces invariants |

---

## Database Schema Highlights

### Inventory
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
    status VARCHAR(20) NOT NULL CHECK (status IN ('RESERVED','COMMITTED','RELEASED')),
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```
**Atomic reservation:**
```sql
UPDATE inventory
SET available = available - :qty, reserved = reserved + :qty
WHERE sale_id = :saleId AND available >= :qty;
-- 0 rows affected → reject
```

### Orders & Idempotency
```sql
orders(id, user_id, sale_id, quantity, amount_minor, currency,
       status, version, created_at, updated_at)
  UNIQUE(user_id, sale_id)

idempotency_keys(user_id, operation, key, request_hash, order_id, created_at)
  UNIQUE(user_id, operation, key)
```

### Outbox & Events
```sql
outbox_events(event_id, aggregate_id, event_type, payload, created_at,
              published_at, attempt_count)

processed_events(consumer_name, event_id, processed_at)
  PRIMARY KEY(consumer_name, event_id)
```

---

## Kafka Topics

| Topic | Key | Purpose |
|-------|-----|---------|
| `inventory.commands.v1` | Order ID | Reserve, commit, release |
| `inventory.events.v1` | Order ID | Reservation outcomes |
| `payment.commands.v1` | Order ID | Initiate charge, query, refund |
| `payment.events.v1` | Order ID | Payment outcomes |
| `order.events.v1` | Order ID | Order lifecycle |
| `*.dlt` | Original key | Dead letter inspection |

- Ordering: per partition, not across topics
- Use state transition guards for out-of-order delivery
- Inventory correctness from PostgreSQL, not Kafka ordering

---

## Testing Strategy

| Layer | Tools | Focus |
|-------|-------|-------|
| Unit | JUnit 5, Mockito, fake clock | Algorithms, state transitions, validation |
| Integration | Testcontainers (Redis, PostgreSQL, Kafka) | Real locking, replay semantics |
| Contract | Schema compatibility, HTTP behavior | Idempotency, event schemas |
| Concurrency | Barriers, latches, deadlines | Invariant assertions under race |
| E2E | Docker Compose, multiple instances | Payment faults, recovery |
| Performance | JMH (algorithms), Gatling (HTTP) | Throughput, p50/p95/p99, accepted vs rejected |

### Required Failure Experiments
- 100 threads, 1 unit → only 1 reservation succeeds
- Duplicate order requests → 1 logical order, 1 reservation
- Duplicate Kafka event → 1 business effect
- Service crash after DB commit → outbox publishes on recovery
- Relay crash after Kafka publish → duplicate harmless
- Consumer crash after DB commit before offset ack → replay deduplicated
- Payment success, response lost → reconciliation finds charge
- Payment definitive failure → reservation released once
- Late/out-of-order events → guarded transitions protect terminal state
- Redis outage → configured 503/fallback, no inventory corruption
- Slow payment service → bounded in-flight, controlled recovery
- Multiple gateway replicas → shared distributed limit behaves correctly
- Queue full → explicit rejection, memory bounded
- Hot sale under load → measure row-lock contention

---

## Observability

**Metrics (Micrometer + Actuator + Prometheus/Grafana):**

| Area | Key Measurements |
|------|------------------|
| Gateway | Offered/accepted/rejected rate, HTTP status, p95/p99, Redis decision time |
| Rate Limiter | Algorithm, scope, decision reason, active key estimate |
| Admission | Queue depth, oldest ticket age, admissions, expired tickets |
| Order | Orders by state, Saga age, stuck workflows, e2e confirmation latency |
| Inventory | Reservation/commit/release counts, available stock, invariant violations |
| Payment | Success, decline, timeout, unknown, duplicate charge attempts |
| Kafka | Consumer lag, processing time, retry/DLT counts, outbox backlog age |
| JVM | Heap, GC, threads, executor utilization, CPU |
| Database | Pool wait, active connections, lock waits, transaction duration |

**Tracing:** OpenTelemetry + correlation IDs propagated through HTTP and Kafka headers

**Logging:** Structured, order/event IDs in logs (not metric labels)

---

## Roadmap Summary (from Development Guide §19)

| Phase | Focus | Exit Criteria |
|-------|-------|---------------|
| 1 | Core Java algorithms | Deterministic tests pass; explain token bucket, JMM, CAS |
| 2 | Redis + Spring Boot starter | Independent demo app imports starter, gets correct behavior |
| 3 | Business service foundation | Multi-instance inventory tests prove zero overselling |
| 4 | Admission + concurrency | Bounded queue, duplicate-safe, controlled admission |
| 5 | Kafka, Saga, recovery | Async workflow recovers from duplicates, lost responses, restarts |
| 6 | Resilience + advanced RL | System bounded during overload; adaptive behavior measured |
| 7 | Performance engineering | Explain bottlenecks with data; publish env, results, limits |
| 8 | Deployment + polish | Reviewer can clone, build, run, verify without undocumented steps |

---

## Interview Preparation (Guide §20)

Be ready to explain from **your implementation**:

| Question | Your Demo |
|----------|-----------|
| Token bucket vs fixed-window bursts? | Compare boundary burst vs refill |
| Is `ConcurrentHashMap` enough for compound ops? | Reproduce race; show atomic compute |
| `volatile` vs locking vs CAS? | Visibility, atomicity, immutable state |
| Why `synchronized` fails across instances? | Two JVMs vs same inventory row |
| Redis Lua atomicity? | Script execution, expiry, failover, slots |
| Spring auto-configuration? | Starter imported by independent demo |
| Self-invocation bypasses AOP? | Intercepted vs internal call demo |
| Transaction rollback? | Stock, reservation, outbox roll back together |
| Prevent duplicate payment? | Idempotent processing + replay tests |
| Why Saga not global transaction? | Eventual consistency + compensation |
| Payment succeeds but timeout? | Reconciliation path + retained reservation |
| Kafka exactly-once? | Transactional outbox + consumer dedup |
| Cascading failures? | Timeouts, bulkheads, adaptive limits |
| Throughput with replicas? | Measurements + shared bottlenecks |
| Virtual vs platform threads? | Measured thread/pool behavior |
| Debug p99 latency? | Trace, JFR, DB lock waits |

---

## Git & Commit Conventions

- **Branch:** `main` (default)
- **Commit message format:**
  ```
  <type>(<scope>): <subject>

  <body>

  Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
  ```
- **Types:** feat, fix, refactor, test, docs, chore, perf
- **PR description ends with:**
  ```
  🤖 Generated with [Claude Code](https://claude.com/claude-code)
  ```

---

## Definition of Done (Guide §23)

- [ ] Core library independently usable without Spring
- [ ] Starter independently demonstrated in another application
- [ ] Local and distributed rate limits verified under concurrency
- [ ] Admission queue bounded and duplicate-safe
- [ ] Inventory and payment invariants validated across service instances
- [ ] Kafka replay, outbox recovery, payment reconciliation demonstrated
- [ ] Tests and CI reproducible on documented infrastructure
- [ ] Performance claims backed by measured evidence
- [ ] Architecture decisions and limitations documented
- [ ] README makes engineering work easy for recruiters/interviewers to verify

**Guiding principle:** Build fewer components deeply rather than many superficially. Every algorithm, library, and infrastructure choice should have a corresponding problem, test, and explanation.

---

## Quick Reference: Key Commands

```bash
# Build & test
./mvnw test
./mvnw clean install -DskipTests

# Run single test class
./mvnw test -Dtest=FixedWindowRateLimiterTest

# Run with specific JVM args
MAVEN_OPTS="-Xmx2g" ./mvnw test

# Check formatting (when configured)
./mvnw spotless:check

# Dependency tree
./mvnw dependency:tree

# Generate project report
./mvnw site
```

---

## Environment Notes

- **JDK:** 21 LTS (required)
- **Maven:** Wrapper (`./mvnw`) — downloads on first run
- **Docker:** Required for Testcontainers, Docker Compose (infra)
- **IDE:** IntelliJ IDEA (project uses Maven; import `pom.xml`)

---

## Related Files to Create (Future)

- `docs/adr/ADR-001-token-bucket-vs-sliding-window.md`
- `docs/adr/ADR-002-redis-distributed-limits.md`
- `docs/adr/ADR-003-postgresql-authoritative-inventory.md`
- `docs/adr/ADR-004-orchestrated-saga.md`
- `docs/adr/ADR-005-transactional-outbox.md`
- `docs/adr/ADR-006-mvc-services-reactive-gateway.md`
- `docs/adr/ADR-007-fifo-admission-token-redemption.md`
- `docs/adr/ADR-008-adaptive-rate-controller.md`
- `docs/architecture.md` (exported Mermaid diagrams as SVG/PNG)
- `docs/api/*.md` (OpenAPI specs or endpoint docs)

---

*Last updated: 2026-12-02*  
*Document version: 1.0*  
*Project status: Phase 1/8 — Core algorithms*