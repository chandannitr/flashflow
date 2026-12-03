# ADR-007: FIFO Admission with Token Redemption

**Status:** Accepted
**Date:** 2026-12-04

## Context

Hot sales need fair admission: first-come-first-served, no queue jumping, bounded memory.

## Decision

**Redis Sorted Set Queue + Token Hash**

### Join Queue (`admission-service/src/main/resources/queue.lua`)
```lua
-- ZADD ticket with score = timestamp (ms)
redis.call('ZADD', queueKey, timestamp, ticketId)
-- Return position (0-based rank)
return redis.call('ZRANK', queueKey, ticketId) + 1
```

### Poll for Admission
- Worker admits head of queue at `QUEUE_RATE` (default 100/s)
- Admitted ticket → token stored in Redis Hash with TTL (5 min)
- Client polls `/queue/{ticketId}` → gets `ADMITTED` + `admissionToken`

### Token Redemption (Order Service)
```lua
-- redeem.lua: atomic check-and-delete
local token = redis.call('HGET', tokenKey, ticketId)
if token == admissionToken then
    redis.call('HDEL', tokenKey, ticketId)
    redis.call('ZREM', queueKey, ticketId)
    return 1  -- valid
end
return 0  -- invalid/already used
```

### Bounded Queue
- `QUEUE_CAPACITY` (default 1000) — reject with 429 when full
- `QUEUE_RATE` (default 100/s) — controls admission flow
- Tickets expire after 5 min (TTL on token hash)

### Fairness Guarantees
- FIFO: sorted set score = join timestamp
- No duplicate tickets: `ZADD` with `NX` option
- Token binding: single-use, tied to ticketId

## Why Not Kafka/Kafka Streams?
- Lower latency (Redis sub-ms vs Kafka ~5ms)
- Simpler for single admission instance
- Sorted set gives exact position for polling UI

## Consequences

### Positive
- True FIFO with position visibility
- Bounded memory (capacity + TTL)
- Single admission instance (simpler scaling)

### Negative
- Admission is single-instance bottleneck (mitigated: high capacity, low latency)
- Redis SPOF for queue (fail-closed → 503)
- Scaling requires Redis Cluster + hash tags

---

*Related: ADR-002 (Redis), ADR-004 (Saga)*