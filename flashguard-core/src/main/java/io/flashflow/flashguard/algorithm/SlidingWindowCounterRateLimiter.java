package io.flashflow.flashguard.algorithm;

import io.flashflow.flashguard.*;
import io.flashflow.flashguard.time.NanoClock;

import java.math.BigInteger;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/** Weights the previous window linearly and rounds the estimated usage upward. */
public final class SlidingWindowCounterRateLimiter implements RateLimiter {
    private final ConcurrentHashMap<String, Counts> counts = new ConcurrentHashMap<>();
    private final long capacity, window, origin;
    private final NanoClock clock;

    private static final class Counts {
        long index, previous, current;
    }

    public SlidingWindowCounterRateLimiter(RateLimitPolicy policy, NanoClock clock) {
        this.capacity = policy.capacity();
        this.window = policy.window().toNanos();
        this.clock = clock;
        origin = clock.nanoTime();
    }

    @Override
    public RateLimitDecision tryAcquire(String key, long permits) {
        if (key == null || key.isBlank() || permits <= 0)
            throw new IllegalArgumentException("Invalid key or weight");
        Counts c = counts.computeIfAbsent(key, ignored -> new Counts());
        synchronized (c) {
            long elapsed = clock.nanoTime() - origin;
            long index = elapsed / window;
            long left = window - elapsed % window;
            if (c.index != index) {
                c.previous = index - c.index == 1 ? c.current : 0;
                c.current = 0;
                c.index = index;
            }
            long weighted =
                    BigInteger.valueOf(c.previous)
                            .multiply(BigInteger.valueOf(left))
                            .add(BigInteger.valueOf(window - 1))
                            .divide(BigInteger.valueOf(window))
                            .longValueExact();
            long remaining = capacity - c.current - weighted;
            if (permits <= remaining) {
                c.current += permits;
                return new RateLimitDecision(true, remaining - permits, Optional.empty());
            }
            if (permits > capacity)
                return new RateLimitDecision(false, remaining, Optional.empty());
            long budget = capacity - permits;
            BigInteger width = BigInteger.valueOf(window);
            Duration wait;
            if (budget >= c.current) {
                long allowedLeft =
                        width.multiply(BigInteger.valueOf(budget - c.current))
                                .divide(BigInteger.valueOf(c.previous))
                                .longValueExact();
                wait = Duration.ofNanos(left - allowedLeft);
            } else {
                long allowedLeft =
                        width.multiply(BigInteger.valueOf(budget))
                                .divide(BigInteger.valueOf(c.current))
                                .longValueExact();
                wait = Duration.ofNanos(left).plusNanos(window - allowedLeft);
            }
            return new RateLimitDecision(false, remaining, Optional.of(wait));
        }
    }
}
