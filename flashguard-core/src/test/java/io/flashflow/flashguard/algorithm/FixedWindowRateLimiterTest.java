package io.flashflow.flashguard.algorithm;

import io.flashflow.flashguard.RateLimitPolicy;
import io.flashflow.flashguard.time.FakeNanoClock;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

class FixedWindowRateLimiterTest {
    private final FakeNanoClock clock = new FakeNanoClock();
    private final FixedWindowRateLimiter limiter =
            new FixedWindowRateLimiter(new RateLimitPolicy(3, Duration.ofSeconds(1)), clock);

    @Test
    void consumesWeightedPermitsAndReportsTimeUntilReset() {
        var first = limiter.tryAcquire("alice", 2);
        assertTrue(first.allowed());
        assertEquals(1, first.remainingPermits());
        assertTrue(first.retryAfter().isEmpty());

        clock.advance(Duration.ofMillis(750));
        var rejected = limiter.tryAcquire("alice", 2);
        assertFalse(rejected.allowed());
        assertEquals(1, rejected.remainingPermits());
        assertEquals(Optional.of(Duration.ofMillis(250)), rejected.retryAfter());
        assertTrue(limiter.tryAcquire("alice", 1).allowed());
        assertFalse(limiter.tryAcquire("alice", 1).allowed());

        clock.advance(Duration.ofMillis(250));
        assertTrue(limiter.tryAcquire("alice", 3).allowed());
    }

    @Test
    void isolatesKeysAndResetsAfterMultipleIdleWindows() {
        assertTrue(limiter.tryAcquire("alice", 3).allowed());
        assertTrue(limiter.tryAcquire("bob", 3).allowed());
        clock.advance(Duration.ofSeconds(10));
        assertTrue(limiter.tryAcquire("alice", 3).allowed());
    }

    @Test
    void rejectsRequestsAboveCapacityWithoutRetryGuidanceOrDebit() {
        var rejected = limiter.tryAcquire("alice", Long.MAX_VALUE);
        assertFalse(rejected.allowed());
        assertEquals(3, rejected.remainingPermits());
        assertTrue(rejected.retryAfter().isEmpty());
        assertTrue(limiter.tryAcquire("alice", 3).allowed());
    }

    @Test
    void rejectsInvalidInputs() {
        assertThrows(IllegalArgumentException.class, () -> limiter.tryAcquire("alice", 0));
        assertThrows(IllegalArgumentException.class, () -> limiter.tryAcquire("alice", -1));
        assertThrows(IllegalArgumentException.class, () -> limiter.tryAcquire(" ", 1));
        assertThrows(IllegalArgumentException.class, () -> limiter.tryAcquire(null, 1));
        assertThrows(IllegalArgumentException.class, () -> new RateLimitPolicy(0, Duration.ofSeconds(1)));
        assertThrows(IllegalArgumentException.class, () -> new RateLimitPolicy(1, Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> new RateLimitPolicy(1, Duration.ofSeconds(Long.MAX_VALUE)));
    }
}
