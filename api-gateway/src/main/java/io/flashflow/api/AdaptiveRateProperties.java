package io.flashflow.api;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

/**
 * Configuration properties for the adaptive rate controller.
 */
@Validated
@ConfigurationProperties(prefix = "gateway.adaptive")
public class AdaptiveRateProperties {

    /**
     * Enable adaptive rate limiting.
     */
    private boolean enabled = false;

    /**
     * Minimum allowed rate (requests per second).
     */
    @Min(1)
    private int minRate = 10;

    /**
     * Maximum allowed rate (requests per second).
     */
    @Min(1)
    @Max(100000)
    private int maxRate = 1000;

    /**
     * Decrease factor when latency/error thresholds exceeded (e.g., 0.8 = 20% reduction).
     */
    @Min(1)
    @Max(100)
    private int decreaseFactorPercent = 80;

    /**
     * Increase amount when conditions are good (requests per second).
     */
    @Min(1)
    private int increaseStep = 50;

    /**
     * Number of consecutive good intervals before increasing.
     */
    @Min(1)
    private int increaseConsecutiveIntervals = 3;

    /**
     * p95 latency threshold in milliseconds to trigger decrease.
     */
    @Min(1)
    private int latencyThresholdMs = 250;

    /**
     * Error rate threshold (percentage) to trigger decrease.
     */
    @Min(1)
    @Max(100)
    private int errorRateThresholdPercent = 2;

    /**
     * Minimum sample count per interval for decision making.
     */
    @Min(1)
    private int minSampleCount = 20;

    /**
     * Cooldown period in seconds after a rate change.
     */
    @Min(0)
    private int cooldownSeconds = 10;

    /**
     * Interval in seconds for rate evaluation.
     */
    @Min(1)
    private int evaluationIntervalSeconds = 10;

    @jakarta.validation.constraints.AssertTrue(message = "minRate must not exceed maxRate")
    public boolean isRangeValid() { return minRate <= maxRate; }

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public int getMinRate() {
        return minRate;
    }

    public void setMinRate(int minRate) {
        this.minRate = minRate;
    }

    public int getMaxRate() {
        return maxRate;
    }

    public void setMaxRate(int maxRate) {
        this.maxRate = maxRate;
    }

    public int getDecreaseFactorPercent() {
        return decreaseFactorPercent;
    }

    public void setDecreaseFactorPercent(int decreaseFactorPercent) {
        this.decreaseFactorPercent = decreaseFactorPercent;
    }

    public int getIncreaseStep() {
        return increaseStep;
    }

    public void setIncreaseStep(int increaseStep) {
        this.increaseStep = increaseStep;
    }

    public int getIncreaseConsecutiveIntervals() {
        return increaseConsecutiveIntervals;
    }

    public void setIncreaseConsecutiveIntervals(int increaseConsecutiveIntervals) {
        this.increaseConsecutiveIntervals = increaseConsecutiveIntervals;
    }

    public int getLatencyThresholdMs() {
        return latencyThresholdMs;
    }

    public void setLatencyThresholdMs(int latencyThresholdMs) {
        this.latencyThresholdMs = latencyThresholdMs;
    }

    public int getErrorRateThresholdPercent() {
        return errorRateThresholdPercent;
    }

    public void setErrorRateThresholdPercent(int errorRateThresholdPercent) {
        this.errorRateThresholdPercent = errorRateThresholdPercent;
    }

    public int getMinSampleCount() {
        return minSampleCount;
    }

    public void setMinSampleCount(int minSampleCount) {
        this.minSampleCount = minSampleCount;
    }

    public int getCooldownSeconds() {
        return cooldownSeconds;
    }

    public void setCooldownSeconds(int cooldownSeconds) {
        this.cooldownSeconds = cooldownSeconds;
    }

    public int getEvaluationIntervalSeconds() {
        return evaluationIntervalSeconds;
    }

    public void setEvaluationIntervalSeconds(int evaluationIntervalSeconds) {
        this.evaluationIntervalSeconds = evaluationIntervalSeconds;
    }
}