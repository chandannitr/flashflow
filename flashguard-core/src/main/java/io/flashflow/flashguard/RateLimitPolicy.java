package io.flashflow.flashguard;

import java.time.Duration;
import java.util.Objects;

public record RateLimitPolicy(long capacity, Duration window) {
    public RateLimitPolicy {
        Objects.requireNonNull(window, "window");
        if (capacity <= 0 || window.isZero() || window.isNegative()) {
            throw new IllegalArgumentException("Capacity and window must be positive");
        }
        try {
            window.toNanos();
        } catch (ArithmeticException exception) {
            throw new IllegalArgumentException("Window must fit in a signed nanosecond count", exception);
        }
    }
}
