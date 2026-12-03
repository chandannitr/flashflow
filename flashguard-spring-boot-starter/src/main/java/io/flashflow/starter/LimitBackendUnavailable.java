package io.flashflow.starter;

public class LimitBackendUnavailable extends RuntimeException {
    public LimitBackendUnavailable(Throwable cause) {
        super("Rate-limit service unavailable", cause);
    }
}
