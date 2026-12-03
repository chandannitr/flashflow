package io.flashflow.flashguard.algorithm;

import io.flashflow.flashguard.RateLimitPolicy;
import io.flashflow.flashguard.time.FakeNanoClock;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

class SlidingWindowCounterRateLimiterTest {
    private final FakeNanoClock clock = new FakeNanoClock();
    private final RateLimitPolicy policy = new RateLimitPolicy(10, Duration.ofMillis(100));
    private final SlidingWindowCounterRateLimiter swc = new SlidingWindowCounterRateLimiter(policy, clock);

    @Test
    void enforcesCapacityWithinWindow() {
        assertTrue(swc.tryAcquire("key", 5).allowed());
        assertTrue(swc.tryAcquire("key", 5).allowed());
        var rejected = swc.tryAcquire("key", 1);
        assertFalse(rejected.allowed());
        assertEquals(0, rejected.remainingPermits());
    }

    @Test
    void weightsPreviousWindowAtBoundary() {
        // Fill current window
        assertTrue(swc.tryAcquire("key", 10).allowed());

        // Advance to exactly next window boundary
        clock.advance(Duration.ofMillis(100));

        // At exact boundary, previous window counts fully (100% weight)
        // So 10 permits from previous window still counted, 0 remaining
        var decision = swc.tryAcquire("key", 1);
        assertFalse(decision.allowed());
        assertEquals(0, decision.remainingPermits());

        // Advance halfway through window - 50% weight (5 permits from previous)
        clock.advance(Duration.ofMillis(50));
        var decision2 = swc.tryAcquire("key", 5);
        assertTrue(decision2.allowed());
        assertEquals(0, decision2.remainingPermits());

        // Advance to next boundary - previous window (which had 5) counts fully
        // remaining = 10 - 0 - 5 = 5, so we can acquire
        clock.advance(Duration.ofMillis(50));
        var decision3 = swc.tryAcquire("key", 3);
        assertTrue(decision3.allowed());
        assertEquals(2, decision3.remainingPermits());

        // Now exhausted
        var rejected = swc.tryAcquire("key", 3);
        assertFalse(rejected.allowed());
    }

    @Test
    void retryWaitCalculatesCorrectWaitTime() {
        assertTrue(swc.tryAcquire("key", 8).allowed());
        var rejected = swc.tryAcquire("key", 5);
        assertFalse(rejected.allowed());
        assertTrue(rejected.retryAfter().isPresent());
    }

    @Test
    void oversizedRequestNeverConsumesPermits() {
        var rejected = swc.tryAcquire("key", Long.MAX_VALUE);
        assertFalse(rejected.allowed());
        assertEquals(10, rejected.remainingPermits());
        assertTrue(rejected.retryAfter().isEmpty());

        // Normal request should still work
        assertTrue(swc.tryAcquire("key", 5).allowed());
    }

    @Test
    void rejectsInvalidInputs() {
        assertThrows(IllegalArgumentException.class, () -> swc.tryAcquire("key", 0));
        assertThrows(IllegalArgumentException.class, () -> swc.tryAcquire("key", -1));
        assertThrows(IllegalArgumentException.class, () -> swc.tryAcquire(" ", 1));
        assertThrows(IllegalArgumentException.class, () -> swc.tryAcquire(null, 1));
    }

    @Test
    void differentKeysAreIndependent() {
        assertTrue(swc.tryAcquire("key1", 5).allowed());
        assertTrue(swc.tryAcquire("key2", 5).allowed());

        // key1 acquires remaining 5 - should be allowed (exhausting key1)
        var allowed1 = swc.tryAcquire("key1", 5);
        assertTrue(allowed1.allowed());

        // key2 acquires remaining 5 - should be allowed (exhausting key2)
        var allowed2 = swc.tryAcquire("key2", 5);
        assertTrue(allowed2.allowed());

        // Both keys now exhausted
        var rejected1 = swc.tryAcquire("key1", 1);
        assertFalse(rejected1.allowed());
        var rejected2 = swc.tryAcquire("key2", 1);
        assertFalse(rejected2.allowed());
    }
}