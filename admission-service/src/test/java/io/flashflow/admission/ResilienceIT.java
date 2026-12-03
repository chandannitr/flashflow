package io.flashflow.admission;

import com.sun.net.httpserver.HttpServer;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.*;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.client.RestClient;
import org.springframework.web.server.ResponseStatusException;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

@Timeout(15)
class ResilienceIT {
    private final CountDownLatch release = new CountDownLatch(1);
    private final AtomicInteger calls = new AtomicInteger();
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private final ExecutorService serverThreads = Executors.newVirtualThreadPerTaskExecutor();
    private HttpServer server;
    private CircuitBreaker breaker;
    private Admission admission;
    private final Jwt buyer = Jwt.withTokenValue("test").header("alg","test").subject("buyer").build();

    @BeforeEach void start() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1",0),32);
        server.setExecutor(serverThreads);
        server.createContext("/", exchange -> {
            calls.incrementAndGet();
            try {
                release.await(10,TimeUnit.SECONDS);
                exchange.sendResponseHeaders(503,-1);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            } finally {
                exchange.close();
            }
        });
        server.start();
        var config = new RestClientConfig();
        breaker = config.inventoryCircuitBreaker(config.circuitBreakerRegistry());
        var inventory = RestClient.create("http://127.0.0.1:" + server.getAddress().getPort());
        admission = new Admission(mock(StringRedisTemplate.class),inventory,breaker,config.timeLimiter(),metrics,100,10);
    }

    @AfterEach void stop() {
        release.countDown();
        admission.stop();
        server.stop(0);
        serverThreads.shutdownNow();
        metrics.close();
    }

    private ResponseStatusException rejected() {
        var error = assertThrows(ResponseStatusException.class, () -> admission.join(UUID.randomUUID(),buyer));
        assertEquals(503,error.getStatusCode().value());
        return error;
    }

    @Test void openBreakerPreventsAnotherInventoryCall() {
        release.countDown();
        for (int i=0; i<10; i++) rejected();
        assertEquals(CircuitBreaker.State.OPEN,breaker.getState());
        rejected();
        assertEquals(10,calls.get());
    }

    @Test void timeLimiterBoundsAnUnresponsiveInventoryCall() {
        assertTimeout(Duration.ofSeconds(5), () -> assertInstanceOf(TimeoutException.class,rejected().getCause()));
        assertEquals(1,calls.get());
    }

    @Test void fullLookupPoolRejectsImmediately() throws Exception {
        try (var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            var results = new ArrayList<Future<ResponseStatusException>>();
            for (int i=0; i<24; i++) results.add(callers.submit(this::rejected));
            try {
                long deadline = System.nanoTime()+TimeUnit.SECONDS.toNanos(2);
                var queued = metrics.get("executor.queued").tag("name","sale.lookups").gauge();
                while ((calls.get()<8 || queued.value()<16) && System.nanoTime()<deadline) Thread.sleep(5);
                assertEquals(8,calls.get());
                assertEquals(16,queued.value());
                assertInstanceOf(RejectedExecutionException.class,rejected().getCause());
            } finally { release.countDown(); }
            for (var result : results) result.get(5,TimeUnit.SECONDS);
        }
    }
}
