package io.flashflow.benchmarks;

import io.flashflow.flashguard.RateLimitDecision;
import io.flashflow.flashguard.algorithm.TokenBucketRateLimiter;

import org.openjdk.jmh.annotations.*;
import org.openjdk.jmh.infra.ThreadParams;

import java.util.concurrent.TimeUnit;

@State(Scope.Benchmark)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Fork(2)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
public class BucketBenchmark {
    @Param({"MONITOR", "LOCK", "CAS"})
    public TokenBucketRateLimiter.Strategy strategy;

    @Param({"hot", "independent"})
    public String distribution;

    private TokenBucketRateLimiter limiter;

    @Setup
    public void setup() {
        limiter = new TokenBucketRateLimiter(1000, 1000, strategy, System::nanoTime);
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
