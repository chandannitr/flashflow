package io.flashflow.admission;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.timelimiter.TimeLimiter;
import io.github.resilience4j.timelimiter.TimeLimiterConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.ClientHttpRequestFactory;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

import java.time.Duration;

@Configuration
public class RestClientConfig {

    @Bean
    ClientHttpRequestFactory requestFactory(@Value("${inventory-service.connect-timeout-ms:3000}") int connectTimeout,
                                             @Value("${inventory-service.read-timeout-ms:3000}") int readTimeout) {
        var factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(connectTimeout);
        factory.setReadTimeout(readTimeout);
        return factory;
    }

    @Bean
    CircuitBreakerRegistry circuitBreakerRegistry() {
        return CircuitBreakerRegistry.ofDefaults();
    }

    @Bean
    CircuitBreaker inventoryCircuitBreaker(CircuitBreakerRegistry registry) {
        return registry.circuitBreaker("inventory",
                CircuitBreakerConfig.custom()
                        .ignoreExceptions(org.springframework.web.server.ResponseStatusException.class)
                        .slidingWindowSize(20)
                        .minimumNumberOfCalls(10)
                        .failureRateThreshold(50)
                        .waitDurationInOpenState(Duration.ofSeconds(30))
                        .permittedNumberOfCallsInHalfOpenState(5)
                        .build());
    }

    @Bean
    TimeLimiter timeLimiter() {
        return TimeLimiter.of(TimeLimiterConfig.custom()
                .timeoutDuration(Duration.ofSeconds(3))
                .build());
    }

    @Bean
    RestClient inventoryRestClient(RestClient.Builder builder, ClientHttpRequestFactory requestFactory,
                                    @Value("${inventory-service.base-url:http://inventory:8080}") String baseUrl) {
        return builder
                .requestFactory(requestFactory)
                .baseUrl(baseUrl)
                .defaultHeader("Accept", "application/json")
                .build();
    }
}