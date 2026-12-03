package io.flashflow.starter;

import io.flashflow.flashguard.*;
import io.flashflow.flashguard.algorithm.*;
import io.flashflow.redis.RedisBucket;

import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.*;
import org.aspectj.lang.reflect.MethodSignature;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.*;
import org.springframework.boot.context.properties.*;
import org.springframework.context.annotation.Bean;
import org.springframework.context.expression.MethodBasedEvaluationContext;
import org.springframework.core.DefaultParameterNameDiscoverer;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.expression.spel.standard.SpelExpressionParser;

import java.time.Duration;
import java.util.*;

@AutoConfiguration
@EnableConfigurationProperties(FlashGuardConfiguration.Settings.class)
@ConditionalOnProperty(prefix = "flashguard", name = "enabled", matchIfMissing = true)
public class FlashGuardConfiguration {
    public record Policy(String algorithm, int capacity, int refillPerSecond, Duration window) {}

    @ConfigurationProperties("flashguard")
    public record Settings(Map<String, Policy> policies) {}

    public record Registry(Map<String, RateLimiter> policies) {}

    @Bean
    @ConditionalOnMissingBean
    Registry flashGuardRegistry(Settings settings, ObjectProvider<StringRedisTemplate> redis) {
        Map<String, RateLimiter> limiters = new HashMap<>();
        if (settings.policies() != null)
            settings.policies()
                    .forEach(
                            (name, p) -> {
                                RateLimiter limiter =
                                        switch (p.algorithm()) {
                                            case "FIXED_WINDOW" ->
                                                    new FixedWindowRateLimiter(
                                                            new RateLimitPolicy(
                                                                    p.capacity(), p.window()));
                                            case "SLIDING_WINDOW_LOG" ->
                                                    new SlidingWindowLogRateLimiter(
                                                            new RateLimitPolicy(
                                                                    p.capacity(), p.window()));
                                            case "TOKEN_BUCKET" ->
                                                    new TokenBucketRateLimiter(
                                                            p.capacity(),
                                                            p.refillPerSecond(),
                                                            TokenBucketRateLimiter.Strategy.CAS,
                                                            System::nanoTime);
                                            case "SLIDING_WINDOW_COUNTER" ->
                                                    new SlidingWindowCounterRateLimiter(
                                                            new RateLimitPolicy(
                                                                    p.capacity(), p.window()),
                                                            System::nanoTime);
                                            case "LEAKY_BUCKET" ->
                                                    new LeakyBucketRateLimiter(
                                                            p.capacity(),
                                                            p.refillPerSecond(),
                                                            System::nanoTime);
                                            case "REDIS_TOKEN_BUCKET" ->
                                                    new RedisBucket(
                                                            redis.getObject(),
                                                            name,
                                                            p.capacity(),
                                                            p.refillPerSecond());
                                            default ->
                                                    throw new IllegalArgumentException(
                                                            "Unknown rate-limit algorithm "
                                                                    + p.algorithm());
                                        };
                                limiters.put(name, limiter);
                            });
        return new Registry(Map.copyOf(limiters));
    }

    @Bean
    Advice flashGuardAdvice(Registry registry) {
        return new Advice(registry);
    }

    @Aspect
    public static class Advice {
        private final Registry registry;
        private final SpelExpressionParser parser = new SpelExpressionParser();
        private final java.util.concurrent.ConcurrentMap<
                        String, org.springframework.expression.Expression>
                expressions = new java.util.concurrent.ConcurrentHashMap<>();
        private final DefaultParameterNameDiscoverer names = new DefaultParameterNameDiscoverer();

        public Advice(Registry registry) {
            this.registry = registry;
        }

        @Around("@annotation(rule)")
        public Object apply(ProceedingJoinPoint call, RateLimit rule) throws Throwable {
            var method = ((MethodSignature) call.getSignature()).getMethod();
            var context =
                    new MethodBasedEvaluationContext(
                            call.getTarget(), method, call.getArgs(), names);
            String key =
                    expressions
                            .computeIfAbsent(rule.key(), parser::parseExpression)
                            .getValue(context, String.class);
            var limiter =
                    Objects.requireNonNull(
                            registry.policies().get(rule.policy()),
                            "Missing policy " + rule.policy());
            RateLimitDecision decision;
            try {
                decision = limiter.tryAcquire(key, 1);
            } catch (org.springframework.dao.DataAccessException unavailable) {
                throw new LimitBackendUnavailable(unavailable);
            }
            if (!decision.allowed()) throw new LimitExceeded(decision);
            return call.proceed();
        }
    }
}
