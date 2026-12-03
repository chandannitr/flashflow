package io.flashflow.flashguard.algorithm;

import io.flashflow.flashguard.RateLimitDecision;
import io.flashflow.flashguard.RateLimitPolicy;
import io.flashflow.flashguard.RateLimiter;
import io.flashflow.flashguard.time.NanoClock;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/** Limits accepted permits in the trailing interval (now - window, now]. */
public final class SlidingWindowLogRateLimiter implements RateLimiter {
    private final long capacity;
    private final long windowNanos;
    private final NanoClock clock;
    private final ConcurrentHashMap<String, Window> windows = new ConcurrentHashMap<>();

    public SlidingWindowLogRateLimiter(RateLimitPolicy policy) {
        this(policy, System::nanoTime);
    }

    public SlidingWindowLogRateLimiter(RateLimitPolicy policy, NanoClock clock) {
        this.capacity = policy.capacity();
        this.windowNanos = policy.window().toNanos();
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    @Override
    public RateLimitDecision tryAcquire(String key, long permits) {
        if (key == null || key.isBlank() || permits <= 0) {
            throw new IllegalArgumentException("A nonblank key and positive permits are required");
        }

        Window window = permits > capacity ? windows.get(key) : windows.computeIfAbsent(key, k -> new Window());
        if (window == null) {
            return new RateLimitDecision(false, capacity, Optional.empty());
        }

        synchronized (window) {
            long now = clock.nanoTime();
            window.expire(now, windowNanos);
            long remaining = capacity - window.used;
            if (permits > capacity) {
                return new RateLimitDecision(false, remaining, Optional.empty());
            }
            if (permits > remaining) {
                long wait = window.nanosUntilReleased(permits - remaining, now, windowNanos);
                return new RateLimitDecision(false, remaining, Optional.of(Duration.ofNanos(wait)));
            }
            window.events.addLast(new Admission(now, permits));
            window.used += permits;
            return new RateLimitDecision(true, remaining - permits, Optional.empty());
        }
    }

    private record Admission(long time, long permits) {}

    private static final class Window {
        private final ArrayDeque<Admission> events = new ArrayDeque<>();
        private long used;

        private void expire(long now, long windowNanos) {
            while (!events.isEmpty() && now - events.getFirst().time() >= windowNanos) {
                used -= events.removeFirst().permits();
            }
        }

        private long nanosUntilReleased(long needed, long now, long windowNanos) {
            for (Admission event : events) {
                needed -= event.permits();
                if (needed <= 0) {
                    return windowNanos - (now - event.time());
                }
            }
            throw new IllegalStateException("Admission log does not account for used permits");
        }
    }
}
