package io.flashflow.flashguard.algorithm;

import io.flashflow.flashguard.RateLimitPolicy;
import io.flashflow.flashguard.time.FakeNanoClock;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

class SlidingWindowLogRateLimiterTest {
    private final FakeNanoClock clock = new FakeNanoClock();
    private final RateLimitPolicy policy = new RateLimitPolicy(5, Duration.ofMillis(100));
    private final SlidingWindowLogRateLimiter sliding = new SlidingWindowLogRateLimiter(policy, clock);

    @Test
    void enforcesTheRollingBudgetAcrossAFixedWindowBoundary() {
        var fixed = new FixedWindowRateLimiter(policy, clock);
        clock.advance(Duration.ofMillis(99));
        assertTrue(fixed.tryAcquire("sale", 5).allowed());
        assertTrue(sliding.tryAcquire("sale", 5).allowed());

        clock.advance(Duration.ofMillis(1));
        assertTrue(fixed.tryAcquire("sale", 5).allowed());
        var rejected = sliding.tryAcquire("sale", 5);
        assertFalse(rejected.allowed());
        assertEquals(Optional.of(Duration.ofMillis(99)), rejected.retryAfter());
        assertTrue(sliding.tryAcquire("other", 5).allowed());

        clock.advance(Duration.ofMillis(99));
        assertTrue(sliding.tryAcquire("sale", 5).allowed());
    }

    @Test
    void retryWaitsForEnoughWeightedAdmissionsToExpire() {
        assertEquals(3, sliding.tryAcquire("sale", 2).remainingPermits());
        clock.advance(Duration.ofMillis(30));
        assertEquals(1, sliding.tryAcquire("sale", 2).remainingPermits());
        var rejected = sliding.tryAcquire("sale", 4);
        assertFalse(rejected.allowed());
        assertEquals(1, rejected.remainingPermits());
        assertEquals(Optional.of(Duration.ofMillis(100)), rejected.retryAfter());

        clock.advance(Duration.ofMillis(70));
        assertEquals(3, sliding.tryAcquire("sale", 4).remainingPermits());
        clock.advance(Duration.ofMillis(30));
        var admitted = sliding.tryAcquire("sale", 4);
        assertTrue(admitted.allowed());
        assertEquals(1, admitted.remainingPermits());
        assertTrue(admitted.retryAfter().isEmpty());
    }

    @Test
    void oversizedRequestsReportCurrentBalanceAndNeverConsumePermits() {
        assertEquals(5, sliding.tryAcquire("sale", Long.MAX_VALUE).remainingPermits());
        assertTrue(sliding.tryAcquire("sale", 3).allowed());
        var rejected = sliding.tryAcquire("sale", Long.MAX_VALUE);
        assertFalse(rejected.allowed());
        assertEquals(2, rejected.remainingPermits());
        assertTrue(rejected.retryAfter().isEmpty());
        assertTrue(sliding.tryAcquire("sale", 2).allowed());
        clock.advance(policy.window());
        assertEquals(5, sliding.tryAcquire("sale", Long.MAX_VALUE).remainingPermits());
    }

    @Test
    void rejectsInvalidInputs() {
        assertThrows(IllegalArgumentException.class, () -> sliding.tryAcquire("sale", 0));
        assertThrows(IllegalArgumentException.class, () -> sliding.tryAcquire("sale", -1));
        assertThrows(IllegalArgumentException.class, () -> sliding.tryAcquire(" ", 1));
        assertThrows(IllegalArgumentException.class, () -> sliding.tryAcquire(null, 1));
    }
}
