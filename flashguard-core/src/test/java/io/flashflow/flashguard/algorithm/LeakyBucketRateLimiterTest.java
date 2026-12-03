package io.flashflow.flashguard.algorithm;

import io.flashflow.flashguard.RateLimitDecision;
import io.flashflow.flashguard.RateLimitPolicy;
import io.flashflow.flashguard.time.FakeNanoClock;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

class LeakyBucketRateLimiterTest {
    private final FakeNanoClock clock = new FakeNanoClock();

    // LeakyBucket is implemented as TokenBucket with MONITOR strategy
    // capacity = bucket size, drainPerSecond = refill rate
    private final LeakyBucketRateLimiter bucket = new LeakyBucketRateLimiter(10, 5, clock);

    @Test
    void allowsBurstUpToCapacity() {
        assertTrue(bucket.tryAcquire("key", 10).allowed());
        var rejected = bucket.tryAcquire("key", 1);
        assertFalse(rejected.allowed());
        assertEquals(0, rejected.remainingPermits());
    }

    @Test
    void refillsAtDrainRateOverTime() {
        assertTrue(bucket.tryAcquire("key", 10).allowed());

        // Advance time by 1 second - should refill 5 permits
        clock.advance(Duration.ofSeconds(1));

        var decision = bucket.tryAcquire("key", 5);
        assertTrue(decision.allowed());
        assertEquals(0, decision.remainingPermits());
    }

    @Test
    void oversizedRequestNeverConsumesPermits() {
        var rejected = bucket.tryAcquire("key", Long.MAX_VALUE);
        assertFalse(rejected.allowed());
        assertEquals(10, rejected.remainingPermits());
        assertTrue(rejected.retryAfter().isEmpty());

        // Normal request should still work
        assertTrue(bucket.tryAcquire("key", 5).allowed());
    }

    @Test
    void retryWaitCalculatesCorrectTime() {
        assertTrue(bucket.tryAcquire("key", 10).allowed());

        // Request 15 - more than capacity
        var rejected = bucket.tryAcquire("key", 15);
        assertFalse(rejected.allowed());
        assertTrue(rejected.retryAfter().isEmpty()); // oversized requests get no retry

        // Request within capacity but no permits available
        var rejected2 = bucket.tryAcquire("key", 5);
        assertFalse(rejected2.allowed());
        assertTrue(rejected2.retryAfter().isPresent());
    }

    @Test
    void rejectsInvalidInputs() {
        assertThrows(IllegalArgumentException.class, () -> bucket.tryAcquire("key", 0));
        assertThrows(IllegalArgumentException.class, () -> bucket.tryAcquire("key", -1));
        assertThrows(IllegalArgumentException.class, () -> bucket.tryAcquire(" ", 1));
        assertThrows(IllegalArgumentException.class, () -> bucket.tryAcquire(null, 1));
    }

    @Test
    void differentKeysAreIndependent() {
        assertTrue(bucket.tryAcquire("key1", 5).allowed());
        assertTrue(bucket.tryAcquire("key2", 5).allowed());

        // key1 acquires remaining 5 - should be allowed (exhausting key1)
        var allowed1 = bucket.tryAcquire("key1", 5);
        assertTrue(allowed1.allowed());

        // key2 acquires remaining 5 - should be allowed (exhausting key2)
        var allowed2 = bucket.tryAcquire("key2", 5);
        assertTrue(allowed2.allowed());

        // Both keys now exhausted
        var rejected1 = bucket.tryAcquire("key1", 1);
        assertFalse(rejected1.allowed());
        var rejected2 = bucket.tryAcquire("key2", 1);
        assertFalse(rejected2.allowed());
    }

    @Test
    void bucketDoesNotExceedCapacity() {
        // Fill bucket
        assertTrue(bucket.tryAcquire("key", 10).allowed());

        // Advance time by 10 seconds - would refill 50 permits but capped at 10
        clock.advance(Duration.ofSeconds(10));

        // Should still only have capacity worth of permits
        assertTrue(bucket.tryAcquire("key", 10).allowed());
        var rejected = bucket.tryAcquire("key", 1);
        assertFalse(rejected.allowed());
    }
}