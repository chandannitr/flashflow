package io.flashflow.api;

import io.flashflow.redis.RedisBucket;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.cloud.gateway.route.*;
import org.springframework.cloud.gateway.route.builder.RouteLocatorBuilder;
import org.springframework.context.annotation.*;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.*;
import org.springframework.security.config.web.server.ServerHttpSecurity;
import org.springframework.security.oauth2.jwt.*;
import org.springframework.security.web.server.SecurityWebFilterChain;
import org.springframework.web.server.ServerWebExchange;

import reactor.core.publisher.*;

import java.util.*;

import javax.crypto.spec.SecretKeySpec;

@Configuration
public class Gateway {
    @Bean
    org.springframework.web.server.WebFilter correlation() {
        return (exchange, chain) -> {
            String supplied = exchange.getRequest().getHeaders().getFirst("X-Correlation-ID");
            String id =
                    supplied != null && supplied.matches("[a-zA-Z0-9-]{1,64}")
                            ? supplied
                            : UUID.randomUUID().toString();
            exchange.getResponse().getHeaders().set("X-Correlation-ID", id);
            return chain.filter(
                    exchange.mutate()
                            .request(r -> r.headers(h -> h.set("X-Correlation-ID", id)))
                            .build());
        };
    }

    @Bean
    RouteLocator routes(RouteLocatorBuilder builder) {
        return builder.routes()
                .route(
                        "queue",
                        r ->
                                r.path("/v1/sales/*/queue", "/v1/sales/*/queue/**")
                                        .uri("http://admission:8080"))
                .route(
                        "sales",
                        r -> r.path("/v1/admin/sales", "/v1/sales/*").uri("http://inventory:8080"))
                .route("payments", r -> r.path("/v1/admin/payments/callback", "/v1/payments/*")
                        .uri("http://payment:8080"))
                .route(
                        "orders",
                        r -> r.path("/v1/orders", "/v1/orders/**").uri("http://orders:8080"))
                .build();
    }

    @Bean
    SecurityWebFilterChain security(
            ServerHttpSecurity http, @Value("${JWT_SECRET}") String secret) {
        var decoder =
                NimbusReactiveJwtDecoder.withSecretKey(
                                new SecretKeySpec(Base64.getDecoder().decode(secret), "HmacSHA256"))
                        .build();
        decoder.setJwtValidator(
                new org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator<>(
                        JwtValidators.createDefaultWithIssuer("flashflow-local"),
                        new JwtClaimValidator<String>("sub", sub -> sub != null && !sub.isBlank()),
                        new JwtClaimValidator<java.time.Instant>(
                                "exp", java.util.Objects::nonNull)));
        return http.csrf(ServerHttpSecurity.CsrfSpec::disable)
                .authorizeExchange(
                        a ->
                                a.pathMatchers("/actuator/health")
                                        .permitAll()
                                        .pathMatchers("/actuator/prometheus")
                                        .hasAnyAuthority("SCOPE_metrics", "SCOPE_admin")
                                        .pathMatchers("/v1/admin/**", "/v1/payments/**", "/actuator/**")
                                        .hasAuthority("SCOPE_admin")
                                        .pathMatchers("/v1/**")
                                        .hasAnyAuthority("SCOPE_customer", "SCOPE_admin")
                                        .anyExchange()
                                        .authenticated())
                .oauth2ResourceServer(o -> o.jwt(j -> j.jwtDecoder(decoder)))
                .build();
    }

    @Bean
    GlobalFilter limits(
            ReactiveStringRedisTemplate redis,
            @Value("${gateway.capacity:100}") int capacity,
            @Value("${gateway.rate:50}") int rate,
            AdaptiveRate adaptive,
            org.springframework.core.env.Environment env) {
        if (capacity < 1 || capacity > 100000 || rate < 1 || rate > 100000)
            throw new IllegalArgumentException("Invalid gateway limit");
        Map<String, Integer> capacities = new HashMap<>();
        Map<String, Integer> rates = new HashMap<>();
        for (String scope : List.of("user", "ip", "route", "global")) {
            int cap =
                    env.getProperty(
                            "gateway.limits." + scope + ".capacity", Integer.class, capacity);
            int refill = env.getProperty("gateway.limits." + scope + ".rate", Integer.class, rate);
            if (cap < 1 || cap > 1000000 || refill < 1 || refill > 1000000)
                throw new IllegalArgumentException("Invalid " + scope + " limit");
            capacities.put(scope, cap);
            rates.put(scope, refill);
        }
        return (exchange, chain) ->
                exchange.getPrincipal()
                        .flatMap(
                                user -> {
                                    var remote = exchange.getRequest().getRemoteAddress();
                                    var route =
                                            (Route)
                                                    exchange.getAttribute(
                                                            org.springframework.cloud.gateway
                                                                    .support.ServerWebExchangeUtils
                                                                    .GATEWAY_ROUTE_ATTR);
                                    var keys =
                                            List.of(
                                                    "user:" + user.getName(),
                                                    "ip:"
                                                            + (remote == null
                                                                    ? "unknown"
                                                                    : remote.getAddress()
                                                                            .getHostAddress()),
                                                    "route:" + route.getId(),
                                                    "global");
                                    return adaptive.currentRate(rates.get("global"))
                                            .flatMap(
                                                    effectiveRate ->
                                                            Flux.fromIterable(keys)
                                                                    .concatMap(
                                                                            key -> {
                                                                                String scope =
                                                                                        key.split(
                                                                                                        ":",
                                                                                                        2)[
                                                                                                0];
                                                                                return redis
                                                                                        .execute(
                                                                                                RedisBucket
                                                                                                        .SCRIPT,
                                                                                                List
                                                                                                        .of(
                                                                                                                "ff:rl:edge:"
                                                                                                                        + key),
                                                                                                List
                                                                                                        .of(
                                                                                                                Integer
                                                                                                                        .toString(
                                                                                                                                capacities
                                                                                                                                        .get(
                                                                                                                                                scope)),
                                                                                                                Integer
                                                                                                                        .toString(
                                                                                                                                key
                                                                                                                                                .equals(
                                                                                                                                                        "global")
                                                                                                                                        ? effectiveRate
                                                                                                                                        : rates
                                                                                                                                                .get(
                                                                                                                                                        scope)),
                                                                                                                "1"));
                                                                            },
                                                                            1)
                                                                    .filter(balance -> balance < 0)
                                                                    .next()
                                                                    .defaultIfEmpty(0L)
                                                                    .onErrorResume(
                                                                            DataAccessException
                                                                                    .class,
                                                                            error ->
                                                                                    Mono.just(
                                                                                            Long
                                                                                                    .MIN_VALUE))
                                                                    .flatMap(
                                                                            balance -> {
                                                                                if (balance
                                                                                        == Long
                                                                                                .MIN_VALUE)
                                                                                    return reject(
                                                                                            exchange,
                                                                                            HttpStatus
                                                                                                    .SERVICE_UNAVAILABLE);
                                                                                if (balance < 0) {
                                                                                    exchange.getResponse()
                                                                                            .getHeaders()
                                                                                            .set(
                                                                                                    "Retry-After",
                                                                                                    Long
                                                                                                            .toString(
                                                                                                                    ((-balance)
                                                                                                                                            / 1_000_001
                                                                                                                                    + 999)
                                                                                                                            / 1000));
                                                                                    return reject(
                                                                                            exchange,
                                                                                            HttpStatus
                                                                                                    .TOO_MANY_REQUESTS);
                                                                                }
                                                                                long started =
                                                                                        System
                                                                                                .nanoTime();
                                                                                return chain.filter(
                                                                                                exchange)
                                                                                        .then(
                                                                                                Mono
                                                                                                        .defer(
                                                                                                                () -> {
                                                                                                                    var
                                                                                                                            status =
                                                                                                                                    exchange.getResponse()
                                                                                                                                            .getStatusCode();
                                                                                                                    return adaptive
                                                                                                                            .observe(
                                                                                                                                    (System
                                                                                                                                                            .nanoTime()
                                                                                                                                                    - started)
                                                                                                                                            / 1_000_000,
                                                                                                                                    status
                                                                                                                                                    != null
                                                                                                                                            && status
                                                                                                                                                    .is5xxServerError(),
                                                                                                                                    rates
                                                                                                                                            .get(
                                                                                                                                                    "global"));
                                                                                                                }));
                                                                            }));
                                });
    }

    private Mono<Void> reject(ServerWebExchange exchange, HttpStatus status) {
        exchange.getResponse().setStatusCode(status);
        exchange.getResponse().getHeaders().setContentType(MediaType.APPLICATION_PROBLEM_JSON);
        String id = exchange.getResponse().getHeaders().getFirst("X-Correlation-ID");
        String json =
                "{\"status\":"
                        + status.value()
                        + ",\"title\":\""
                        + status.getReasonPhrase()
                        + "\",\"code\":\""
                        + status.name()
                        + "\",\"correlationId\":\""
                        + id
                        + "\"}";
        return exchange.getResponse()
                .writeWith(
                        Mono.just(
                                exchange.getResponse()
                                        .bufferFactory()
                                        .wrap(
                                                json.getBytes(
                                                        java.nio.charset.StandardCharsets.UTF_8))));
    }
}
