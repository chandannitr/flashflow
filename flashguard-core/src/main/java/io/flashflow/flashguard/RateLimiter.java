package io.flashflow.flashguard;

public interface RateLimiter {
    RateLimitDecision tryAcquire(String key, long permits);
}
