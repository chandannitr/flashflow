package io.flashflow.starter;

import io.flashflow.flashguard.RateLimitDecision;

public class LimitExceeded extends RuntimeException {
    public final RateLimitDecision decision;

    public LimitExceeded(RateLimitDecision decision) {
        super("Rate limit exceeded");
        this.decision = decision;
    }
}
