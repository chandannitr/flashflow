package io.flashflow.flashguard.algorithm;

import static org.junit.jupiter.api.Assertions.*;

import io.flashflow.flashguard.RateLimitPolicy;
import io.flashflow.flashguard.RateLimiter;
import io.flashflow.flashguard.time.FakeNanoClock;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

class RateLimiterConcurrencyTest {
    @Test
    void demonstratesHowASeparateReadAndWriteCanOversubscribeOnePermit() throws Exception {
        var bothRead = new CountDownLatch(2);
        var counter = new java.util.concurrent.atomic.AtomicInteger(1);
        java.util.concurrent.Callable<Boolean> naiveAcquire =
                () -> {
                    int remaining = counter.get();
                    bothRead.countDown();
                    assertTrue(
                            bothRead.await(10, TimeUnit.SECONDS),
                            "Both reads must precede either write");
                    if (remaining == 0) {
                        return false;
                    }
                    counter.set(remaining - 1);
                    return true;
                };
        var executor = Executors.newFixedThreadPool(2);
        try {
            var first = executor.submit(naiveAcquire);
            var second = executor.submit(naiveAcquire);
            assertTrue(first.get(10, TimeUnit.SECONDS));
            assertTrue(second.get(10, TimeUnit.SECONDS));
            assertEquals(0, counter.get());
        } finally {
            executor.shutdownNow();
        }
    }

    static List<RateLimiter> limiters() {
        var policy = new RateLimitPolicy(10, Duration.ofSeconds(1));
        return List.of(
                new FixedWindowRateLimiter(policy, new FakeNanoClock()),
                new SlidingWindowLogRateLimiter(policy, new FakeNanoClock()),
                new SlidingWindowCounterRateLimiter(policy, new FakeNanoClock()),
                new LeakyBucketRateLimiter(10, 10, new FakeNanoClock()),
                new TokenBucketRateLimiter(
                        10, 10, TokenBucketRateLimiter.Strategy.MONITOR, new FakeNanoClock()),
                new TokenBucketRateLimiter(
                        10, 10, TokenBucketRateLimiter.Strategy.LOCK, new FakeNanoClock()),
                new TokenBucketRateLimiter(
                        10, 10, TokenBucketRateLimiter.Strategy.CAS, new FakeNanoClock()));
    }

    @ParameterizedTest
    @MethodSource("limiters")
    void admitsExactlyTenOfOneHundredRequestsAtTheSameTime(RateLimiter limiter) throws Exception {
        int callers = 100;
        var ready = new CountDownLatch(callers);
        var start = new CountDownLatch(1);
        var executor = Executors.newFixedThreadPool(callers);
        try {
            List<Future<Boolean>> results = new ArrayList<>();
            for (int i = 0; i < callers; i++) {
                results.add(
                        executor.submit(
                                () -> {
                                    ready.countDown();
                                    assertTrue(
                                            start.await(10, TimeUnit.SECONDS),
                                            "Start signal timed out");
                                    return limiter.tryAcquire("hot-key", 1).allowed();
                                }));
            }
            assertTrue(ready.await(10, TimeUnit.SECONDS), "Workers did not start in time");
            start.countDown();

            int admitted = 0;
            for (Future<Boolean> result : results) {
                if (result.get(10, TimeUnit.SECONDS)) {
                    admitted++;
                }
            }
            assertEquals(10, admitted);
            assertFalse(limiter.tryAcquire("hot-key", 1).allowed());
        } finally {
            executor.shutdownNow();
        }
    }
}
