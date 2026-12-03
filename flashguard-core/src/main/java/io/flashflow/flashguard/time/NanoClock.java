package io.flashflow.flashguard.time;

/** Supplies monotonic readings in nanoseconds from an arbitrary origin. */
@FunctionalInterface
public interface NanoClock {
    long nanoTime();
}
