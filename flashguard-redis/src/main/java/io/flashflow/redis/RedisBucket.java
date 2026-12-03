package io.flashflow.redis;

import io.flashflow.flashguard.*;

import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.time.Duration;
import java.util.*;

public class RedisBucket implements RateLimiter {
    public static final DefaultRedisScript<Long> SCRIPT = new DefaultRedisScript<>();

    static {
        SCRIPT.setLocation(new ClassPathResource("flashguard/token-bucket.lua"));
        SCRIPT.setResultType(Long.class);
    }

    private final StringRedisTemplate redis;
    private final String prefix;
    private final int capacity;
    private final int rate;

    public RedisBucket(StringRedisTemplate redis, String prefix, int capacity, int rate) {
        if (capacity < 1 || capacity > 1000000 || rate < 1 || rate > 1000000)
            throw new IllegalArgumentException("Capacity and refill must be between 1 and 1000000");
        this.redis = redis;
        this.prefix = prefix;
        this.capacity = capacity;
        this.rate = rate;
    }

    @Override
    public RateLimitDecision tryAcquire(String key, long permits) {
        if (key == null || key.isBlank() || permits < 1)
            throw new IllegalArgumentException("Invalid key or weight");
        long cost = Math.min(permits, (long) capacity + 1);
        long value =
                redis.execute(
                        SCRIPT,
                        List.of("ff:rl:" + prefix + ":" + key),
                        Integer.toString(capacity),
                        Integer.toString(rate),
                        Long.toString(cost));
        return value >= 0
                ? new RateLimitDecision(true, value, Optional.empty())
                : new RateLimitDecision(
                        false,
                        (-value) % 1_000_001,
                        permits > capacity
                                ? Optional.empty()
                                : Optional.of(Duration.ofMillis((-value) / 1_000_001)));
    }
}
