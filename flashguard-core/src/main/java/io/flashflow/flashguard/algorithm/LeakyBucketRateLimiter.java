package io.flashflow.flashguard.algorithm;

import io.flashflow.flashguard.*;
import io.flashflow.flashguard.time.NanoClock;

/** Immediate leaky-bucket meter. Free space equals token credit at the same drain rate. */
public final class LeakyBucketRateLimiter implements RateLimiter {
    private final TokenBucketRateLimiter freeSpace;

    public LeakyBucketRateLimiter(int capacity, int drainPerSecond, NanoClock clock) {
        freeSpace =
                new TokenBucketRateLimiter(
                        capacity, drainPerSecond, TokenBucketRateLimiter.Strategy.MONITOR, clock);
    }

    @Override
    public RateLimitDecision tryAcquire(String key, long permits) {
        return freeSpace.tryAcquire(key, permits);
    }
}
