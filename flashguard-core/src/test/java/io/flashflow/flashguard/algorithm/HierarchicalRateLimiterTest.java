package io.flashflow.flashguard.algorithm;

import io.flashflow.flashguard.RateLimitDecision;
import io.flashflow.flashguard.RateLimitPolicy;
import io.flashflow.flashguard.time.FakeNanoClock;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

class HierarchicalRateLimiterTest {
    private final FakeNanoClock clock = new FakeNanoClock();
    private final RateLimitPolicy userPolicy = new RateLimitPolicy(5, Duration.ofSeconds(1));
    private final RateLimitPolicy ipPolicy = new RateLimitPolicy(10, Duration.ofSeconds(1));
    private final RateLimitPolicy globalPolicy = new RateLimitPolicy(100, Duration.ofSeconds(1));

    @Test
    void allowsWhenAllScopesAllow() {
        var userLimiter = new FixedWindowRateLimiter(userPolicy, clock);
        var ipLimiter = new FixedWindowRateLimiter(ipPolicy, clock);
        var globalLimiter = new FixedWindowRateLimiter(globalPolicy, clock);

        var hierarchical = new HierarchicalRateLimiter(List.of(userLimiter, ipLimiter, globalLimiter));

        var decision = hierarchical.tryAcquire("user1", 1);
        assertTrue(decision.allowed());
        // Returns the last decision (global scope), remaining = 99
        assertEquals(99, decision.remainingPermits());
    }

    @Test
    void rejectsWhenUserScopeExhausted() {
        var userLimiter = new FixedWindowRateLimiter(userPolicy, clock);
        var ipLimiter = new FixedWindowRateLimiter(ipPolicy, clock);
        var globalLimiter = new FixedWindowRateLimiter(globalPolicy, clock);

        var hierarchical = new HierarchicalRateLimiter(List.of(userLimiter, ipLimiter, globalLimiter));

        // Exhaust user scope
        for (int i = 0; i < 5; i++) {
            assertTrue(hierarchical.tryAcquire("user1", 1).allowed());
        }

        var rejected = hierarchical.tryAcquire("user1", 1);
        assertFalse(rejected.allowed());
        assertEquals(0, rejected.remainingPermits());
    }

    @Test
    void rejectsWhenIpScopeExhausted() {
        // Use user policy with high capacity so IP scope is the bottleneck
        var userLimiter = new FixedWindowRateLimiter(new RateLimitPolicy(100, Duration.ofSeconds(1)), clock);
        var ipLimiter = new FixedWindowRateLimiter(new RateLimitPolicy(10, Duration.ofSeconds(1)), clock);
        var globalLimiter = new FixedWindowRateLimiter(globalPolicy, clock);

        var hierarchical = new HierarchicalRateLimiter(List.of(userLimiter, ipLimiter, globalLimiter));

        // Exhaust IP scope (using same key for all scopes)
        for (int i = 0; i < 10; i++) {
            assertTrue(hierarchical.tryAcquire("ip:192.168.1.1", 1).allowed());
        }

        var rejected = hierarchical.tryAcquire("ip:192.168.1.1", 1);
        assertFalse(rejected.allowed());
    }

    @Test
    void conservativeDebitEarlierScopesEvenIfLaterRejects() {
        // User limit=2, IP limit=1 - use same key for both scopes
        var userLimiter = new FixedWindowRateLimiter(new RateLimitPolicy(2, Duration.ofSeconds(1)), clock);
        var ipLimiter = new FixedWindowRateLimiter(new RateLimitPolicy(1, Duration.ofSeconds(1)), clock);

        var hierarchical = new HierarchicalRateLimiter(List.of(userLimiter, ipLimiter));

        // First request: both allow (same key)
        assertTrue(hierarchical.tryAcquire("same-key", 1).allowed());
        // User has 1 remaining, IP has 0 remaining

        // Second request: user allows (1 remaining), IP rejects (0 remaining)
        // Conservative: user already debited for this key
        var rejected = hierarchical.tryAcquire("same-key", 1);
        assertFalse(rejected.allowed());

        // User now has 0 remaining for this key (was debited even though IP rejected)
        var rejected2 = hierarchical.tryAcquire("same-key", 1);
        assertFalse(rejected2.allowed());
    }

    @Test
    void getLastDecisionReturnsDecision() {
        var userLimiter = new FixedWindowRateLimiter(userPolicy, clock);
        var hierarchical = new HierarchicalRateLimiter(List.of(userLimiter));

        hierarchical.tryAcquire("user1", 1);
        var last = hierarchical.getLastDecision("user1");
        assertTrue(last.isPresent());
        assertTrue(last.get().allowed());
    }

    @Test
    void rejectsInvalidInputs() {
        var userLimiter = new FixedWindowRateLimiter(userPolicy, clock);
        var hierarchical = new HierarchicalRateLimiter(List.of(userLimiter));

        assertThrows(IllegalArgumentException.class, () -> hierarchical.tryAcquire("user1", 0));
        assertThrows(IllegalArgumentException.class, () -> hierarchical.tryAcquire("user1", -1));
        assertThrows(IllegalArgumentException.class, () -> hierarchical.tryAcquire(" ", 1));
        assertThrows(IllegalArgumentException.class, () -> hierarchical.tryAcquire(null, 1));
    }

    @Test
    void emptyLimiterListThrows() {
        assertThrows(IllegalArgumentException.class, () -> new HierarchicalRateLimiter(List.of()));
    }
}