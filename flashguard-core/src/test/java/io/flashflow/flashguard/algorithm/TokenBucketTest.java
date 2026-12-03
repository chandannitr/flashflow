package io.flashflow.flashguard.algorithm;

import static org.junit.jupiter.api.Assertions.*;

import io.flashflow.flashguard.time.FakeNanoClock;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;

class TokenBucketTest {
    @org.junit.jupiter.api.Test
    void separateRefillAndDebitCanSpendTheSameRefillTwice() throws Exception {
        var clock = new FakeNanoClock();
        var lastRefill = new java.util.concurrent.atomic.AtomicLong(clock.nanoTime());
        var credit = new java.util.concurrent.atomic.AtomicLong(0);
        var bothCalculated = new java.util.concurrent.CyclicBarrier(2);
        clock.advance(Duration.ofSeconds(1));
        java.util.concurrent.Callable<Boolean> unsafeAcquire = () -> {
            long now = clock.nanoTime();
            long refill = (now - lastRefill.get()) / Duration.ofSeconds(1).toNanos();
            long available = Math.min(1, credit.get() + refill);
            bothCalculated.await(5, java.util.concurrent.TimeUnit.SECONDS);
            if (available == 0) return false;
            lastRefill.set(now);
            credit.set(available - 1);
            return true;
        };
        try (var callers = java.util.concurrent.Executors.newFixedThreadPool(2)) {
            var first = callers.submit(unsafeAcquire);
            var second = callers.submit(unsafeAcquire);
            assertTrue(first.get(5, java.util.concurrent.TimeUnit.SECONDS));
            assertTrue(second.get(5, java.util.concurrent.TimeUnit.SECONDS));
        }
    }

    @ParameterizedTest
    @EnumSource(TokenBucketRateLimiter.Strategy.class)
    void preservesFractionalRefillAndOnlyEvictsFullBalances(
            TokenBucketRateLimiter.Strategy strategy) {
        var clock = new FakeNanoClock();
        var bucket = new TokenBucketRateLimiter(3, 2, strategy, clock);
        assertTrue(bucket.tryAcquire("a", 3).allowed());
        clock.advance(Duration.ofMillis(250));
        bucket.evictFullBuckets();
        assertEquals(Duration.ofMillis(250), bucket.tryAcquire("a", 1).retryAfter().orElseThrow());
        assertTrue(bucket.tryAcquire("b", 3).allowed());
        clock.advance(Duration.ofMillis(250));
        assertTrue(bucket.tryAcquire("a", 1).allowed());
        clock.advance(Duration.ofSeconds(2));
        bucket.evictFullBuckets();
        assertTrue(bucket.tryAcquire("a", 3).allowed());
        assertTrue(bucket.tryAcquire("b", 3).allowed());
    }
}
