package io.flashflow.flashguard.algorithm;

import io.flashflow.flashguard.RateLimitDecision;
import io.flashflow.flashguard.RateLimitPolicy;
import io.flashflow.flashguard.RateLimiter;
import io.flashflow.flashguard.time.NanoClock;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/** Counts permits per key in windows aligned to the limiter's creation time. */
public final class FixedWindowRateLimiter implements RateLimiter {
    private final long capacity;
    private final long windowNanos;
    private final NanoClock clock;
    private final long origin;
    private final ConcurrentHashMap<String, Window> windows = new ConcurrentHashMap<>();

    public FixedWindowRateLimiter(RateLimitPolicy policy) {
        this(policy, System::nanoTime);
    }

    public FixedWindowRateLimiter(RateLimitPolicy policy, NanoClock clock) {
        this.capacity = policy.capacity();
        this.windowNanos = policy.window().toNanos();
        this.clock = Objects.requireNonNull(clock, "clock");
        this.origin = clock.nanoTime();
    }

    @Override
    public RateLimitDecision tryAcquire(String key, long permits) {
        if (key == null || key.isBlank() || permits <= 0) {
            throw new IllegalArgumentException("A nonblank key and positive permits are required");
        }

        if (permits > capacity) {
            // No window can admit this request. Avoid allocating state for it.
            Window current = windows.get(key);
            long interval = (clock.nanoTime() - origin) / windowNanos;
            long remaining = current != null && current.interval() == interval
                    ? current.remaining() : capacity;
            return new RateLimitDecision(false, remaining, Optional.empty());
        }

        Window result = windows.compute(key, (ignored, previous) -> {
            long elapsed = clock.nanoTime() - origin;
            long interval = elapsed / windowNanos;
            long remaining = previous != null && previous.interval() == interval
                    ? previous.remaining() : capacity;
            if (permits <= remaining) {
                return new Window(interval, remaining - permits, Optional.empty());
            }
            Duration retryAfter = Duration.ofNanos(windowNanos - elapsed % windowNanos);
            return new Window(interval, remaining, Optional.of(retryAfter));
        });
        return new RateLimitDecision(result.retryAfter().isEmpty(), result.remaining(), result.retryAfter());
    }

    private record Window(long interval, long remaining, Optional<Duration> retryAfter) {
    }
}
