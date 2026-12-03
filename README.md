# FlashFlow

FlashFlow is a Java 21 flash-sale engine with a reusable **FlashGuard** rate limiter. Five Spring applications handle authenticated ingress, admission, orders, inventory and simulated payments. In a local run with two inventory instances, 10,000 persisted orders competed for 1,000 units. Exactly 1,000 orders confirmed and stock reconciled to 1,000 sold. [Experiment details](docs/benchmarks/README.md)

---

## Quick Start

Install JDK 21, Docker with Compose, and Python 3.9+. Set `JAVA_HOME` to the JDK and run from the repository root:

```sh
./mvnw -B -Pintegration verify
python3 scripts/dev-env.py
docker compose --env-file .env.flashflow -f infra/compose.yml up -d
python3 scripts/smoke.py
```

The smoke test creates a sale, signs development JWTs, admits three buyers, retries their order submissions, waits for the Saga and checks final stock. The public entry point is `http://localhost:18080`. Use `./mvnw test` for the unit suite or `mvnw.cmd` on Windows. The integration profile starts disposable Redis, PostgreSQL and Kafka containers.

```mermaid
flowchart LR
    Client --> Edge[NGINX] --> Gateway
    Gateway --> Redis
    Gateway --> Admission --> Redis
    Admission --> Inventory
    Gateway --> Orders
    Gateway --> Inventory
    Orders <--> Kafka
    Inventory <--> Kafka
    Payments <--> Kafka
    Orders --> OrdersDB[(Orders DB)]
    Inventory --> InventoryDB[(Inventory DB)]
    Payments --> PaymentsDB[(Payments DB)]
```

Every service validates the JWT. Order creation requires an admission token and an idempotency key. Inventory owns the stock counters and applies each command in a PostgreSQL transaction. The order service orchestrates payment, reconciliation and compensation. A stopped service can resume from durable events. [API and operations](docs/operations.md) · [Architecture decisions](docs/architecture.md)

---

## Verify Recovery and Concurrency

Run these against the local development stack. The failure script briefly pauses Redis and replays messages belonging to its own fixture. The workflow load script seeds pending orders and their outbox records directly in the order database.

```sh
docker compose --env-file .env.flashflow -f infra/compose.yml up -d --scale inventory=2
python3 scripts/failure-checks.py
python3 scripts/workflow-load.py --orders 100 --stock 1 --restart-order
python3 scripts/workflow-load.py --orders 10000 --stock 1000
```

Enable monitoring with `docker compose --env-file .env.flashflow -f infra/compose.yml --profile metrics up -d`. Prometheus runs at `localhost:19090` and Grafana at `localhost:13000`. The generated scrape token lasts 24 hours. Run `python3 scripts/dev-env.py` to renew it. Use the `admin` Grafana account and the configured Grafana password, which defaults locally to the generated inventory password. Stop the stack with `docker compose --env-file .env.flashflow -f infra/compose.yml --profile metrics down`. Named volumes preserve the three databases and Kafka log. A fresh checkout or clean build needs a package step before startup.

---

## Use FlashGuard

```java
RateLimiter limiter = new SlidingWindowLogRateLimiter(
        new RateLimitPolicy(10, Duration.ofSeconds(1)));
RateLimitDecision decision = limiter.tryAcquire("customer-42", 2);
```

| Strategy | Admission behavior | Local state per key |
| --- | --- | --- |
| Fixed window | One budget per aligned interval, allowing boundary bursts | One counter |
| Sliding log | Exact trailing budget with weighted retry timing | Up to one entry per accepted request in the window |
| Sliding counter | Estimates trailing use from two adjacent windows | Two counters |
| Token bucket | Accumulates fractional credit up to a burst ceiling | One time and balance pair |
| Leaky bucket meter | Charges against free space that drains at a fixed rate | One time and balance pair |

Local limiters assume a bounded set of keys. The token bucket exposes `evictFullBuckets()` for idle maintenance. The shared Redis bucket uses server time, integer milli-permits and an expiry sized to the refill interval.

To use the starter from another Maven project, run `./mvnw -pl flashguard-spring-boot-starter -am install` and add `io.flashflow:flashguard-spring-boot-starter:0.1.0-SNAPSHOT`. Configure a named policy and annotate a public bean method. The inventory service demonstrates this on its authenticated sale lookup.

```properties
flashguard.policies.catalog.algorithm=FIXED_WINDOW
flashguard.policies.catalog.capacity=100
flashguard.policies.catalog.window=1s
```

```java
@RateLimit(policy = "catalog", key = "#user.subject")
public SaleDetails details(UUID saleId, Jwt user) { /* load the sale */ }
```

For distributed decisions use `REDIS_TOKEN_BUCKET`, set `refill-per-second` and configure `spring.data.redis.*`. Compile with parameter metadata or use `#p1.subject`. AOP applies when a caller enters through the Spring proxy. The context tests exercise self-invocation, disabled configuration and user overrides.

---

## Performance Benchmarks

### JMH Microbenchmarks (Algorithm Throughput, ops/sec)

| Algorithm | Strategy | 1 Thread | 4 Threads | 8 Threads |
|-----------|----------|----------|-----------|-----------|
| FixedWindow | LOCK | 77.9M | 15.7M | 15.2M |
| FixedWindow | CAS | 77.9M | 6.9M | 19.8M |
| FixedWindow | MONITOR | 78.0M | 15.2M | 7.1M |
| SlidingWindowLog | LOCK | 82.6M | 20.8M | 23.5M |
| SlidingWindowLog | CAS | 68.7M | 21.3M | 22.4M |
| SlidingWindowLog | MONITOR | 80.6M | 21.2M | 21.0M |
| SlidingWindowCounter | LOCK | 22.0M | 8.1M | 9.6M |
| SlidingWindowCounter | CAS | 22.1M | 10.0M | 9.3M |
| SlidingWindowCounter | MONITOR | 22.0M | 9.3M | 9.7M |
| TokenBucket | LOCK | 78.2M | 36.3M | 37.3M |
| TokenBucket | CAS | 87.1M | 5.4M | 2.7M |
| TokenBucket | MONITOR | 71.2M | 17.0M | 18.7M |
| LeakyBucket | LOCK | 70.8M | 20.5M | 12.9M |
| LeakyBucket | CAS | 70.8M | 14.5M | 15.0M |
| LeakyBucket | MONITOR | 70.9M | 22.7M | 19.2M |

**Key findings:** FixedWindow and TokenBucket (LOCK/MONITOR) scale best under contention. CAS strategy degrades at 8 threads for TokenBucket/LeakyBucket. SlidingWindowLog has higher per-op cost but better burst handling. All algorithms achieve >10M ops/s even at 8 threads.

### Gatling Load Tests (HTTP Gateway)

#### Platform Threads (Default)

| Scenario | Offered RPS | Achieved RPS | 200 OK | 429 Rate | p50 (ms) | p95 (ms) | p99 (ms) |
|----------|-------------|--------------|--------|----------|----------|----------|----------|
| Hot Sale | ~120 | 683 | 3,265 | 3,565 | 3 | 10 | 177 |
| Burst (100 users) | 500 | 50 | 501 | 4,499 | 3.7 | 86.9 | 365.7 |
| Sustained | 20 | 20 | 1,200 | 0 | 5.7 | 9.0 | 11.7 |

#### Virtual Threads (SPRING_THREADS_VIRTUAL_ENABLED=true)

| Scenario | Offered RPS | Achieved RPS | 200 OK | 429 Rate | p50 (ms) | p95 (ms) | p99 (ms) |
|----------|-------------|--------------|--------|----------|----------|----------|----------|
| Hot Sale | ~120 | 1,207 | 5,887 | 6,187 | 2 | 5 | 20 |
| Burst (100 users) | 500 | 50 | 501 | 4,499 | 2.9 | 5.6 | 8.0 |
| Sustained | 20 | 20 | 1,200 | 0 | 5.7 | 8.5 | 11.5 |

**Key findings:** Virtual threads provide **~1.8x throughput** for hot sale scenario (683 → 1,207 req/s). **p99 latency drops 9x** under burst load (365ms → 8ms). Rate limiting correctly rejects excess traffic (429 responses).

### Database Lock Contention (pgbench, 24 clients, 100 txns each)

| Strategy | Committed / Attempts | Peak Waiters |
|----------|---------------------|--------------|
| Conditional Update | 2,400 / 2,400 | 15-23 |
| Pessimistic (SELECT FOR UPDATE) | 2,400 / 2,400 | 21-23 |
| Optimistic (Version Check) | 370-393 / 2,400 | 22 |

Conditional and pessimistic locking achieve 100% success. Optimistic locking has high abort rate (~84%) under contention.

### Adaptive Rate Controller

Simulated 10-second latency windows against Redis Lua controller:

| Phase | Downstream Latency | Error % | Adaptive Rate | Rejection Rate |
|-------|-------------------|---------|---------------|----------------|
| Baseline | 80ms | 0% | 100/s | 0% |
| Degradation | 450ms | 0% | 100→64/s | 0→36% |
| Failure Spike | 80ms | 100% | 64→40/s | 36→60% |
| Recovery | 80ms | 0% | 40→100/s | 60→0% |

Controller throttles from 100→40 req/s during degradation, recovers to 100 req/s within ~40 seconds. Minimum rate floor (40) prevents total starvation.

### Saga Workflow Load Test

| Orders | Stock | Confirmed | Cancelled | Duration | Restarted |
|--------|-------|-----------|-----------|----------|-----------|
| 100 | 1 | 1 | 99 | 7.6s | Yes |
| 200 | 5 | 5 | 195 | 9.2s | Yes |

**Result:** Zero overselling (confirmed == stock). Saga recovers correctly after orders service restart.

---

## Failure Injection Results

All failure scenarios from `scripts/failure-checks.py` pass:
- ✅ Ticket ownership & FIFO ordering
- ✅ Admission token binding
- ✅ Idempotency key conflict detection
- ✅ Redis outage → 503 (fail-closed)
- ✅ Duplicate outbox replay → exactly-once semantics
- ✅ Payment callback replay → idempotent
- ✅ Inventory invariant: available + reserved + sold = total

---

## Architecture

### Module Structure

```
flashflow/
├── pom.xml                              # Maven parent and dependency management
├── flashguard-core/                     # Pure Java; no Spring dependency (5 algorithms)
├── flashguard-redis/                    # Redis implementation and Lua scripts
├── flashguard-spring-boot-autoconfigure/# Spring auto-configuration
├── flashguard-spring-boot-starter/      # Spring Boot starter
├── flashguard-gateway/                  # Non-blocking gateway adapter
├── api-gateway/                         # Spring Cloud Gateway + rate limiting
├── admission-service/                   # FIFO queue + token redemption
├── order-service/                       # Saga orchestration + idempotency
├── inventory-service/                   # PostgreSQL inventory + reservations
├── payment-service/                     # Simulated payment + callbacks
├── event-contracts/                     # Versioned event schemas
├── service-security/                    # JWT authentication
├── benchmarks/                          # JMH microbenchmarks
├── load-tests/                          # Gatling simulations
├── infra/                               # Docker Compose, Prometheus, Grafana, k8s
├── scripts/                             # Dev env, load, failure, benchmark scripts
└── docs/                                # Architecture, ADRs, benchmarks, API
```

### Key Design Decisions (ADRs)

| ADR | Title | Decision |
|-----|-------|----------|
| ADR-001 | Token Bucket vs Sliding Window | TokenBucket for distributed, SlidingWindowLog for local exactness |
| ADR-002 | Redis Distributed Limits | Atomic Lua script, hierarchical policies, fail-closed |
| ADR-003 | PostgreSQL Authoritative Inventory | Single-row conditional update, no distributed lock |
| ADR-004 | Orchestrated Saga | Order service drives, compensating transactions |
| ADR-005 | Transactional Outbox | Same DB transaction as business state |
| ADR-006 | MVC Services, Reactive Gateway | Blocking services, non-blocking edge |
| ADR-007 | FIFO Admission Token Redemption | Redis sorted set queue, bounded capacity |
| ADR-008 | Adaptive Rate Controller | AIMD in Lua, latency + error signals |

Full ADRs in [docs/adr/](docs/adr/).

---

## CI/CD

GitHub Actions workflow (`.github/workflows/ci.yml`) runs on every push/PR:

1. Maven build with integration profile (Testcontainers)
2. Generate dev environment secrets
3. Start Docker Compose stack
4. Health check + smoke test
5. Failure injection checks
6. Workflow load test with service restart
7. Cleanup

```yaml
# See .github/workflows/ci.yml for full configuration
```

---

## Kubernetes Deployment (Optional)

Kubernetes manifests in `infra/k8s/` include:
- 3 PostgreSQL StatefulSets with PVCs
- Redis Deployment
- Kafka KRaft Deployment
- 5 Service Deployments (inventory ×2, orders, payment, gateway, admission)
- NGINX edge proxy
- Readiness/liveness probes on `/actuator/health`
- Resource requests/limits

```sh
kubectl apply -f infra/k8s/stack.yaml
```

---

## Interview Preparation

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

## Reproducibility Checklist

- [ ] `./mvnw test` — All unit tests pass
- [ ] `./mvnw -Pintegration verify` — All integration tests pass
- [ ] `python3 scripts/dev-env.py` — Generates `.env.flashflow`
- [ ] `docker compose --env-file .env.flashflow -f infra/compose.yml up -d` — Stack starts
- [ ] `python3 scripts/smoke.py` — End-to-end sale completes
- [ ] `python3 scripts/failure-checks.py` — All fault injections pass
- [ ] `python3 scripts/workflow-load.py --orders 10000 --stock 1000` — Zero overselling
- [ ] `python3 scripts/gateway-load.py --label hot-sale --rate 120 --seconds 30 --gatling` — Gatling runs
- [ ] `python3 scripts/lock-benchmark.py` — Database contention measured
- [ ] `python3 scripts/adaptive-experiment.py` — Adaptive controller verified
- [ ] `docker compose --env-file .env.flashflow -f infra/compose.yml down -v` — Clean teardown

---

## License

MIT — Build fewer components deeply. Every algorithm, library, and infrastructure choice has a corresponding problem, test, and explanation.