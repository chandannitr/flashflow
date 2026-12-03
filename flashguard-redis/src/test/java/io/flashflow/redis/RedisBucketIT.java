package io.flashflow.redis;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.*;

import java.util.*;
import java.util.concurrent.*;

@Testcontainers
class RedisBucketIT {
    @Container
    static final GenericContainer<?> redis =
            new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    private LettuceConnectionFactory connect() {
        var client = new LettuceConnectionFactory(redis.getHost(), redis.getMappedPort(6379));
        client.afterPropertiesSet();
        return client;
    }

    @Test
    void independentClientsShareAtomicBalance() throws Exception {
        var first = connect();
        var second = connect();
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var buckets =
                    List.of(
                            new RedisBucket(new StringRedisTemplate(first), "shared", 100, 1),
                            new RedisBucket(new StringRedisTemplate(second), "shared", 100, 1));
            // Warm up both clients before spending from the contested bucket.
            buckets.forEach(b -> b.tryAcquire(UUID.randomUUID().toString(), 1));
            var start = new CountDownLatch(1);
            var results = new ArrayList<Future<Boolean>>();
            for (int i = 0; i < 100; i++) {
                var bucket = buckets.get(i % 2);
                results.add(
                        workers.submit(
                                () -> {
                                    start.await();
                                    return bucket.tryAcquire("sale", 10).allowed();
                                }));
            }
            start.countDown();
            int allowed = 0;
            for (var result : results) if (result.get(5, TimeUnit.SECONDS)) allowed++;
            assertEquals(10, allowed);
            var rejected = buckets.getFirst().tryAcquire("another", 101);
            assertFalse(rejected.allowed());
            assertTrue(rejected.retryAfter().isEmpty());
            assertEquals(100, rejected.remainingPermits());
        } finally {
            first.destroy();
            second.destroy();
        }
    }
}
