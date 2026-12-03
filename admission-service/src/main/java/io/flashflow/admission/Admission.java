package io.flashflow.admission;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.timelimiter.TimeLimiter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.http.*;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.client.RestClient;
import org.springframework.web.server.ResponseStatusException;

import java.util.*;
import java.util.concurrent.*;

@RestController
@RequestMapping("/v1/sales/{sale}/queue")
public class Admission {
    private final StringRedisTemplate redis;
    private final DefaultRedisScript<List> script = new DefaultRedisScript<>();
    private final java.util.concurrent.ThreadPoolExecutor lookups =
            new java.util.concurrent.ThreadPoolExecutor(
                    8,
                    8,
                    0,
                    java.util.concurrent.TimeUnit.SECONDS,
                    new java.util.concurrent.ArrayBlockingQueue<>(16));
    private final RestClient inventory;
    private final CircuitBreaker circuitBreaker;
    private final TimeLimiter timeLimiter;
    private final int capacity;
    private final int rate;

    public Admission(
            StringRedisTemplate redis,
            RestClient inventory,
            CircuitBreaker circuitBreaker,
            TimeLimiter timeLimiter,
            io.micrometer.core.instrument.MeterRegistry meters,
            @Value("${queue.capacity:1000}") int capacity,
            @Value("${queue.rate:100}") int rate) {
        if (capacity < 1 || rate < 1)
            throw new IllegalArgumentException("Queue capacity and rate must be positive");
        this.redis = redis;
        this.inventory = inventory;
        this.circuitBreaker = circuitBreaker;
        this.timeLimiter = timeLimiter;
        io.micrometer.core.instrument.binder.jvm.ExecutorServiceMetrics.monitor(
                meters, lookups, "sale.lookups");
        this.capacity = capacity;
        this.rate = rate;
        script.setLocation(new ClassPathResource("queue.lua"));
        script.setResultType(List.class);
    }

    @jakarta.annotation.PreDestroy
    void stop() {
        lookups.shutdownNow();
    }

    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    public Map<String, String> join(@PathVariable UUID sale, @AuthenticationPrincipal Jwt user) {
        Map details;
        try {
            Callable<Map> lookup = io.opentelemetry.context.Context.current().wrap(
                    () -> circuitBreaker.executeSupplier(() -> lookupSale(sale, user)));
            details = timeLimiter.executeFutureSupplier(() -> lookups.submit(lookup));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Sale lookup interrupted", interrupted);
        } catch (ResponseStatusException response) {
            throw response;
        } catch (Exception unavailable) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Sale lookup unavailable", unavailable);
        }
        if (details == null || !Boolean.TRUE.equals(details.get("open")))
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Sale is closed");
        var result = run("join", sale, user, UUID.randomUUID());
        if ("FULL".equals(result.getFirst()))
            throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS, "Queue full");
        return Map.of("ticketId", result.get(1));
    }

    private Map lookupSale(UUID sale, Jwt user) {
        return inventory.get().uri("/v1/sales/{id}", sale)
                .headers(h -> h.setBearerAuth(user.getTokenValue()))
                .retrieve()
                .onStatus(s -> s.value() == 429, (req, res) -> {
                    throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS, "Sale lookup limited");
                })
                .onStatus(s -> s.value() == 404, (req, res) -> {
                    throw new ResponseStatusException(HttpStatus.NOT_FOUND);
                })
                .body(Map.class);
    }

    @GetMapping("/{ticket}")
    public Map<String, String> poll(
            @PathVariable UUID sale, @PathVariable UUID ticket, @AuthenticationPrincipal Jwt user) {
        var result = run("poll", sale, user, ticket);
        return switch (result.getFirst()) {
            case "ADMITTED" -> Map.of("status", "ADMITTED", "admissionToken", result.get(1));
            case "WAITING" ->
                    Map.of(
                            "status",
                            "WAITING",
                            "position",
                            result.get(1),
                            "retryAfterSeconds",
                            "1");
            default -> throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        };
    }

    @SuppressWarnings("unchecked")
    private List<String> run(String op, UUID sale, Jwt user, UUID ticket) {
        String prefix = "ff:{" + sale + "}:";
        var keys =
                List.of("queue", "sequence", "owners", "expiry", "quota").stream()
                        .map(prefix::concat)
                        .toList();
        try {
            return redis.execute(
                    script,
                    keys,
                    op,
                    user.getSubject(),
                    ticket.toString(),
                    UUID.randomUUID().toString(),
                    Integer.toString(capacity),
                    Integer.toString(rate),
                    prefix);
        } catch (DataAccessException failure) {
            throw new ResponseStatusException(
                    HttpStatus.SERVICE_UNAVAILABLE, "Waiting room unavailable", failure);
        }
    }
}
