package io.flashflow.flashguard;

import java.time.Duration;
import java.util.Optional;

public record RateLimitDecision(boolean allowed, long remainingPermits, Optional<Duration> retryAfter) {
}
