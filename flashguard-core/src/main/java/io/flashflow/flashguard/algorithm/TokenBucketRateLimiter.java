package io.flashflow.flashguard.algorithm;

import io.flashflow.flashguard.*;
import io.flashflow.flashguard.time.NanoClock;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

/** A token balance expressed in billionths of a permit, refilled at an integer rate per second. */
public final class TokenBucketRateLimiter implements RateLimiter {
    public enum Strategy {
        MONITOR,
        LOCK,
        CAS
    }

    private static final long SCALE = 1_000_000_000L;
    private final long capacity;
    private final long rate;
    private final Strategy strategy;
    private final NanoClock clock;
    private final ConcurrentHashMap<String, Cell> buckets = new ConcurrentHashMap<>();

    public TokenBucketRateLimiter(int capacity, int rate, Strategy strategy, NanoClock clock) {
        if (capacity <= 0 || rate <= 0)
            throw new IllegalArgumentException("Capacity and refill must be positive");
        this.capacity = capacity * SCALE;
        this.rate = rate;
        this.strategy = Objects.requireNonNull(strategy);
        this.clock = Objects.requireNonNull(clock);
    }

    private record Balance(long credit, long at) {}

    private record Update(Balance balance, RateLimitDecision decision) {}

    private static final class Cell {
        final ReentrantLock lock = new ReentrantLock();
        final AtomicReference<Balance> value;

        Cell(Balance initial) {
            value = new AtomicReference<>(initial);
        }
    }

    @Override
    public RateLimitDecision tryAcquire(String key, long permits) {
        if (key == null || key.isBlank() || permits <= 0)
            throw new IllegalArgumentException("Invalid key or weight");
        // Null marks a retired cell. Its replacement always starts full.
        while (true) {
            Cell cell =
                    buckets.computeIfAbsent(
                            key, ignored -> new Cell(new Balance(capacity, clock.nanoTime())));
            RateLimitDecision result =
                    switch (strategy) {
                        case CAS -> update(cell, permits);
                        case MONITOR -> {
                            synchronized (cell) {
                                yield update(cell, permits);
                            }
                        }
                        case LOCK -> {
                            cell.lock.lock();
                            try {
                                yield update(cell, permits);
                            } finally {
                                cell.lock.unlock();
                            }
                        }
                    };
            if (result != null) return result;
            buckets.remove(key, cell);
        }
    }

    private RateLimitDecision update(Cell cell, long permits) {
        Balance before;
        Update after;
        do {
            before = cell.value.get();
            if (before == null) return null;
            long now = clock.nanoTime();
            long credit = refilled(before, now);
            boolean possible = permits <= capacity / SCALE;
            boolean allowed = permits <= credit / SCALE;
            long remaining = allowed ? credit - permits * SCALE : credit;
            Optional<Duration> retry =
                    possible && !allowed
                            ? Optional.of(
                                    Duration.ofNanos(Math.ceilDiv(permits * SCALE - credit, rate)))
                            : Optional.empty();
            after =
                    new Update(
                            new Balance(remaining, now),
                            new RateLimitDecision(allowed, remaining / SCALE, retry));
        } while (!cell.value.compareAndSet(before, after.balance()));
        return after.decision();
    }

    private long refilled(Balance balance, long now) {
        long elapsed = now - balance.at();
        long missing = capacity - balance.credit();
        return elapsed >= Math.ceilDiv(missing, rate)
                ? capacity
                : balance.credit() + elapsed * rate;
    }

    public void evictFullBuckets() {
        buckets.forEach(
                (key, cell) -> {
                    Balance state = cell.value.get();
                    if (state != null
                            && refilled(state, clock.nanoTime()) == capacity
                            && cell.value.compareAndSet(state, null)) buckets.remove(key, cell);
                });
    }
}
