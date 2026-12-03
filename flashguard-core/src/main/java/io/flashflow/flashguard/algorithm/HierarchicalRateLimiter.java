package io.flashflow.flashguard.algorithm;

import io.flashflow.flashguard.*;
import io.flashflow.flashguard.time.NanoClock;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Hierarchical rate limiter that checks multiple scopes in sequence.
 *
 * <p>Checks scopes in order (e.g., user → IP → route → global). Earlier scopes
 * may debit even if later scopes reject (conservative approach). For atomic
 * multi-policy enforcement, use a single Redis Lua script with all keys in
 * the same hash slot (future optimization).
 *
 * <p>This implementation is for local (single-JVM) use. For distributed
 * hierarchical limits, use {@link io.flashflow.redis.RedisBucket} with
 * composite keys or the gateway's hierarchical filter.
 */
public final class HierarchicalRateLimiter implements RateLimiter {
    private final List<RateLimiter> limiters;
    private final ConcurrentHashMap<String, RateLimitDecision> lastDecisions = new ConcurrentHashMap<>();

    public HierarchicalRateLimiter(List<RateLimiter> limiters) {
        if (limiters == null || limiters.isEmpty()) {
            throw new IllegalArgumentException("At least one limiter required");
        }
        this.limiters = List.copyOf(limiters);
    }

    @Override
    public RateLimitDecision tryAcquire(String key, long permits) {
        if (key == null || key.isBlank() || permits <= 0) {
            throw new IllegalArgumentException("Invalid key or weight");
        }

        RateLimitDecision finalDecision = null;
        for (RateLimiter limiter : limiters) {
            RateLimitDecision decision = limiter.tryAcquire(key, permits);
            lastDecisions.put(key, decision);
            if (!decision.allowed()) {
                // Conservative: earlier limiters may have debited
                finalDecision = decision;
                break;
            }
            finalDecision = decision;
        }
        return finalDecision != null ? finalDecision : new RateLimitDecision(true, 0, Optional.empty());
    }

    /**
     * Returns the last decision for a key, useful for debugging/metrics.
     */
    public Optional<RateLimitDecision> getLastDecision(String key) {
        return Optional.ofNullable(lastDecisions.get(key));
    }
}