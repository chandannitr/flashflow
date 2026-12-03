# ADR-008: Adaptive Rate Controller (AIMD)

**Status:** Accepted
**Date:** 2026-12-04

## Context

Fixed rate limits don't handle downstream degradation. When inventory/payment slows, gateway should throttle proactively to avoid cascading failures.

## Decision

**AIMD (Additive Increase, Multiplicative Decrease) in Redis Lua**

### Algorithm (`api-gateway/src/main/resources/adaptive.lua`)
```lua
-- Inputs: latency_ms, error_percent, current_rate, config
-- Config: min_rate, max_rate, increase_factor, decrease_factor, latency_threshold, error_threshold

if error_percent > error_threshold or latency_ms > latency_threshold then
    -- Multiplicative decrease
    rate = math.max(min_rate, math.floor(rate * decrease_factor))
else
    -- Additive increase
    rate = math.min(max_rate, math.floor(rate * increase_factor))
end
```

### Configuration (`api-gateway/src/main/java/io/flashflow/api/AdaptiveRateProperties.java`)
```java
@ConfigurationProperties("flashguard.adaptive")
record AdaptiveRateProperties(
    int minRate,           // default 40
    int maxRate,           // default 100
    double increaseFactor, // default 1.05 (5% increase)
    double decreaseFactor, // default 0.8 (20% decrease)
    int latencyThresholdMs, // default 250
    int errorThresholdPercent // default 10
) {}
```

### Behavior (verified by `scripts/adaptive-experiment.py`)
| Phase | Downstream | Error | Rate | Rejection |
|-------|------------|-------|------|-----------|
| Baseline | 80ms | 0% | 100/s | 0% |
| Degraded | 450ms | 0% | 64/s | 36% |
| Error spike | 80ms | 100% | 40/s | 60% |
| Recovery | 80ms | 0% | 100/s | 0% |

- Minimum rate floor (40) prevents total starvation
- Recovers to max within ~40s after degradation ends
- All parameters tunable via properties

### Integration
- Gateway filter reads adaptive rate before Redis token bucket
- If adaptive rate < token bucket rate, use adaptive rate
- Metrics exported: `flashguard_adaptive_rate_current`, `flashguard_adaptive_rejections_total`

## Why AIMD?
- Proven in TCP congestion control
- Simple, predictable, tunable
- Reacts to both latency and errors
- Runs in Redis (no extra service)

## Consequences

### Positive
- Protects downstream during degradation
- Automatic recovery
- No external dependencies

### Negative
- Oscillates near threshold (mitigated: hysteresis via factors)
- Not ML-based (no predictive capability)
- Requires tuning per workload

---

*Related: ADR-001 (Algorithms), ADR-002 (Redis)*