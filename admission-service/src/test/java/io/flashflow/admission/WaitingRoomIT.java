package io.flashflow.admission;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.*;

import java.util.*;

@Testcontainers
class WaitingRoomIT {
    @Container
    static final GenericContainer<?> redis =
            new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    @Test
    void capacityFifoOwnershipAndTokenLifetime() {
        var connection = new LettuceConnectionFactory(redis.getHost(), redis.getMappedPort(6379));
        connection.afterPropertiesSet();
        try {
            var client = new StringRedisTemplate(connection);
            var script = new DefaultRedisScript<List>();
            script.setLocation(new ClassPathResource("queue.lua"));
            script.setResultType(List.class);
            String prefix = "ff:{sale}:";
            var keys =
                    List.of("queue", "sequence", "owners", "expiry", "quota").stream()
                            .map(prefix::concat)
                            .toList();
            java.util.function.Function<String[], List> run =
                    args ->
                            client.execute(
                                    script,
                                    keys,
                                    args[0],
                                    args[1],
                                    args[2],
                                    "issued-" + args[2],
                                    "2",
                                    "1",
                                    prefix);
            assertEquals(List.of("WAITING", "t1"), run.apply(new String[] {"join", "a", "t1"}));
            assertEquals(List.of("WAITING", "t1"), run.apply(new String[] {"join", "a", "dup"}));
            assertEquals(List.of("WAITING", "t2"), run.apply(new String[] {"join", "b", "t2"}));
            assertEquals(List.of("FULL"), run.apply(new String[] {"join", "c", "t3"}));
            assertEquals(List.of("MISSING"), run.apply(new String[] {"poll", "c", "t1"}));
            assertEquals(List.of("WAITING", "2"), run.apply(new String[] {"poll", "b", "t2"}));
            assertEquals(
                    List.of("ADMITTED", "issued-t1"), run.apply(new String[] {"poll", "a", "t1"}));
            assertEquals("a", client.opsForHash().get(prefix + "token:issued-t1", "subject"));
            long ttl = client.getExpire(prefix + "token:issued-t1");
            assertTrue(ttl > 0 && ttl <= 60);
            assertEquals(List.of("WAITING", "t3"), run.apply(new String[] {"join", "c", "t3"}));
            assertEquals(2L, client.opsForZSet().size(prefix + "queue"));
        } finally {
            connection.destroy();
        }
    }
}
