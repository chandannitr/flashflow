# ADR-001: Token Bucket vs Sliding Window for Rate Limiting

**Status:** Accepted
**Date:** 2026-12-04

## Context

FlashFlow needs multiple rate limiting algorithms for different use cases:
- Local in-process limiting (flashguard-core)
- Distributed limiting via Redis (flashguard-redis)
- Adaptive limiting at gateway edge

We need to choose algorithms that cover different trade-offs between accuracy, memory, and burst handling.

## Decision

Implement **five algorithms** in flashguard-core:

| Algorithm | Use Case | Burst Handling | Memory |
|-----------|----------|----------------|--------|
| Fixed Window | Simple, high throughput | Boundary burst (2×) | O(1) per key |
| Sliding Window Log | Exact trailing window | No burst | O(requests in window) |
| Sliding Window Counter | Approximate trailing | Reduced burst | O(1) per key |
| Token Bucket | Smooth rate + burst | Configurable burst | O(1) per key |
| Leaky Bucket | Fixed rate meter | No burst | O(1) per key |

**Distributed (Redis):** Token Bucket only — Lua script atomicity, server time, TTL auto-expiry.

**Adaptive Controller:** AIMD (Additive Increase Multiplicative Decrease) in Lua — reacts to latency + errors.

## Consequences

### Positive
- Developers choose exactness vs performance per endpoint
- Token Bucket works for both local and distributed
- Benchmarks show all algorithms >10M ops/s at 8 threads

### Negative
- More code to maintain
- Choice paralysis — documented in INTERVIEW_PREP.md
- Sliding Window Log memory grows with traffic (mitigated: bounded key sets assumed)

## Implementation

- `flashguard-core/src/main/java/io/flashflow/flashguard/algorithm/`
- Each implements `RateLimiter` interface
- `RateLimitPolicy` record for configuration
- Injectable `NanoClock` for testability
- Three concurrency strategies: LOCK, CAS, MONITOR

## Benchmarks

See `docs/benchmarks/PERFORMANCE_INCIDENT_REPORT.md` and `docs/benchmarks/README.md`.

---

*Related: ADR-002 (Redis Distributed), ADR-008 (Adaptive Controller)*