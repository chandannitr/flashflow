# ADR-006: MVC Services, Reactive Gateway

**Status:** Accepted
**Date:** 2026-12-04

## Context

Spring Boot services can be reactive (WebFlux) or blocking (Spring MVC). We need to choose per service.

## Decision

| Layer | Style | Reason |
|-------|-------|--------|
| **API Gateway** | Reactive (Spring Cloud Gateway) | Non-blocking, handles 10K+ connections, filter chain |
| **Admission** | Blocking (MVC) | Low concurrency (bounded queue), Redis calls, simpler |
| **Orders** | Blocking (MVC) | Saga orchestration, DB transactions, Kafka sync consumer |
| **Inventory** | Blocking (MVC) | PostgreSQL row locks, synchronous commands |
| **Payment** | Blocking (MVC) | Simulated external call, DB transactions |

### Virtual Threads (Java 21)
- Enabled via `SPRING_THREADS_VIRTUAL_ENABLED=true`
- Blocking services run on virtual threads — no thread pool exhaustion
- Gateway stays reactive for maximum connection handling

### Benchmarks
| Thread Model | Hot Sale Throughput | Burst p99 |
|--------------|---------------------|-----------|
| Platform threads | 683 req/s | 366 ms |
| Virtual threads | 1,207 req/s | 8 ms |

Virtual threads give **+77% throughput, -98% p99** for I/O-bound gateway workload.

## Why Not Fully Reactive?
- PostgreSQL JDBC is blocking (R2DBC not mature for our use)
- Kafka sync consumer simpler for exactly-once
- Team familiarity with MVC
- Virtual threads make blocking cheap

## Consequences

### Positive
- Gateway scales to high connection counts
- Services simple, testable, familiar
- Virtual threads eliminate thread pool tuning

### Negative
- Two programming models (reactive + blocking)
- Blocking calls in reactive chain need `subscribeOn` (not needed here — gateway doesn't call services directly)

---

*Related: ADR-007 (Admission), ADR-008 (Adaptive)*