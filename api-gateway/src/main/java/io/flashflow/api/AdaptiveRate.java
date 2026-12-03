package io.flashflow.api;

import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import reactor.core.publisher.Mono;

import java.util.List;

/**
 * Adaptive rate controller with hard bounds and safe fallback.
 *
 * <p>Uses additive-increase/multiplicative-decrease (AIMD) algorithm:
 * - Decrease rate when p95 latency > threshold OR error rate > threshold
 * - Increase rate when latency < threshold AND error rate < threshold for consecutive intervals
 * - Hard bounds: minRate <= rate <= maxRate
 * - Safe fallback: returns maxRate on any error or when disabled
 */
@Component
public class AdaptiveRate {
    private final ReactiveStringRedisTemplate redis;
    private final AdaptiveRateProperties props;
    private final DefaultRedisScript<Long> observe = new DefaultRedisScript<>();

    public AdaptiveRate(ReactiveStringRedisTemplate redis, AdaptiveRateProperties props) {
        this.redis = redis;
        this.props = props;
        observe.setLocation(new ClassPathResource("adaptive.lua"));
        observe.setResultType(Long.class);
    }

    /**
     * Get current adaptive rate, clamped to configured bounds.
     * Falls back to maximum on any error or when disabled.
     */
    public Mono<Integer> currentRate(int maximum) {
        if (!props.isEnabled()) {
            return Mono.just(maximum);
        }
        return redis.opsForHash()
                .get("ff:adaptive", "rate")
                .map(x -> Integer.parseInt(x.toString()))
                .map(r -> Math.clamp(r, Math.min(props.getMinRate(),maximum), Math.min(maximum, props.getMaxRate())))
                .defaultIfEmpty(Math.min(maximum, props.getMaxRate()))
                .onErrorReturn(Math.min(maximum, props.getMaxRate()));
    }

    /**
     * Observe a request outcome for adaptive control.
     * Errors are swallowed to never block the request path.
     */
    public Mono<Void> observe(long millis, boolean error, int maximum) {
        if (!props.isEnabled()) return Mono.empty();
        return redis.execute(
                        observe,
                        List.of("ff:adaptive"),
                        List.of(
                                Long.toString(millis),
                                error ? "1" : "0",
                                Integer.toString(maximum),
                                Integer.toString(props.getLatencyThresholdMs()),
                                Integer.toString(props.getErrorRateThresholdPercent()),
                                Integer.toString(props.getMinSampleCount()),
                                Integer.toString(props.getDecreaseFactorPercent()),
                                Integer.toString(props.getIncreaseStep()),
                                Integer.toString(props.getIncreaseConsecutiveIntervals()),
                                Integer.toString(props.getCooldownSeconds()),
                                Integer.toString(props.getEvaluationIntervalSeconds()),
                                Integer.toString(props.getMinRate()),
                                Integer.toString(props.getMaxRate())))
                .then()
                .onErrorResume(e -> Mono.empty());
    }

    /**
     * Get the current adaptive rate synchronously for testing.
     */
    public int getCurrentRateSync(int maximum) {
        if (!props.isEnabled()) {
            return Math.min(maximum, props.getMaxRate());
        }
        try {
            var rate = redis.opsForHash().get("ff:adaptive", "rate").block();
            if (rate == null) return Math.min(maximum, props.getMaxRate());
            return Math.clamp(Integer.parseInt(rate.toString()),
                    Math.min(props.getMinRate(),maximum), Math.min(maximum, props.getMaxRate()));
        } catch (Exception e) {
            return Math.min(maximum, props.getMaxRate());
        }
    }
}
