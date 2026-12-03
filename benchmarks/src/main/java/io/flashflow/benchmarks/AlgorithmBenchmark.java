package io.flashflow.benchmarks;

import io.flashflow.flashguard.RateLimitDecision;
import io.flashflow.flashguard.RateLimitPolicy;
import io.flashflow.flashguard.RateLimiter;
import io.flashflow.flashguard.algorithm.*;
import io.flashflow.flashguard.time.NanoClock;

import org.openjdk.jmh.annotations.*;
import org.openjdk.jmh.infra.ThreadParams;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

@State(Scope.Benchmark)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Fork(2)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
public class AlgorithmBenchmark {

    @Param({"FixedWindow", "SlidingWindowLog", "SlidingWindowCounter", "TokenBucket", "LeakyBucket"})
    public String algorithm;

    @Param({"LOCK", "CAS", "MONITOR"})
    public String strategy;

    @Param({"hot", "independent"})
    public String distribution;

    private RateLimiter limiter;
    private final AtomicLong clock = new AtomicLong(0);

    @Setup
    public void setup() {
        NanoClock clockSource = () -> clock.getAndAdd(1_000_000); // 1ms per call
        RateLimitPolicy policy = new RateLimitPolicy(1000, Duration.ofSeconds(1));

        switch (algorithm) {
            case "FixedWindow" -> limiter = new FixedWindowRateLimiter(policy, clockSource);
            case "SlidingWindowLog" -> limiter = new SlidingWindowLogRateLimiter(policy, clockSource);
            case "SlidingWindowCounter" -> limiter = new SlidingWindowCounterRateLimiter(policy, clockSource);
            case "TokenBucket" -> limiter = new TokenBucketRateLimiter(1000, 1000,
                    TokenBucketRateLimiter.Strategy.valueOf(strategy), clockSource);
            case "LeakyBucket" -> limiter = new LeakyBucketRateLimiter(1000, 1000, clockSource);
            default -> throw new IllegalStateException("Unknown algorithm: " + algorithm);
        }
    }

    @State(Scope.Thread)
    public static class Key {
        String value;

        @Setup
        public void setup(ThreadParams thread) {
            value = "buyer-" + thread.getThreadIndex();
        }
    }

    @Benchmark
    public RateLimitDecision acquire(Key key) {
        return limiter.tryAcquire(distribution.equals("hot") ? "sale" : key.value, 1);
    }
}