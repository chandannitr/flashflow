package io.flashflow.flashguard.time;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;

public final class FakeNanoClock implements NanoClock {
    private final AtomicLong now = new AtomicLong(-1_000);

    @Override
    public long nanoTime() {
        return now.get();
    }

    public void advance(Duration duration) {
        now.addAndGet(duration.toNanos());
    }
}
