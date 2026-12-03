# ADR-002: Redis Distributed Rate Limiting

**Status:** Accepted
**Date:** 2026-12-04

## Context

Multiple gateway/admission instances need shared rate limit state. Redis provides atomic operations via Lua scripts.

## Decision

### Key Format
```
ff:rl:{scope-and-subject}:policy-version
```
Example: `ff:rl:user:123:create-order:v1`

### Atomic Lua Script (`flashguard-redis/src/main/resources/flashguard/token-bucket.lua`)
- Single EVALSHA call: read → refill → decide → write + TTL refresh
- Uses Redis server time (`redis.call('TIME')`) — no clock sync needed
- Integer milli-permits (1000×) for fixed-point precision
- TTL = refill interval × 2 (auto-expiry for idle keys)

### Hierarchical Policies (api-gateway/AdaptiveRate.java)
Check in sequence: **User → IP → Route → Global**
- Conservative debit: each tier debits even if downstream rejects
- Prevents "token smuggling" but may over-count

### Failure Modes
| Scenario | Behavior |
|----------|----------|
| Rate exceeded | HTTP 429 + `Retry-After` |
| Redis down (admission/order) | Fail closed: HTTP 503 |
| Redis down (catalog reads) | Optional local fallback (weaker) |
| Failover loses state | Limits temporarily weaken; PostgreSQL enforces invariants |

### Cluster Considerations
- Scripts touching multiple keys → same hash slot (use hash tags: `{user:123}`)
- Single-key scripts work across slots

## Consequences

### Positive
- Sub-millisecond latency for rate decisions
- Horizontal scaling of gateway/admission
- No distributed lock needed

### Negative
- Conservative debit may be stricter than expected
- Redis is SPOF for rate limiting (mitigated: fail-closed)
- Lua script debugging harder than Java

## Implementation

- `flashguard-redis/src/main/java/io/flashflow/redis/RedisBucket.java`
- Spring Boot starter auto-configures `RedisBucket` bean
- Configuration via `flashguard.policies.<name>.algorithm=REDIS_TOKEN_BUCKET`

---

*Related: ADR-001 (Algorithm Choice), ADR-008 (Adaptive Controller)*