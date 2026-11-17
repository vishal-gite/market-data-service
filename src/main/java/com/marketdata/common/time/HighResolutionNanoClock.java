package com.marketdata.common.time;

import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

@Component
public class HighResolutionNanoClock extends Clock {

    private static final long MAX_SYSTEM_CLOCK_DRIFT_NANOS = 100_000_000L;

    private record ClockAnchor(long epochNanos, long nanoTime) {}

    private final Clock baseUtcClock;
    private final AtomicReference<ClockAnchor> anchor;

    public HighResolutionNanoClock() {
        this(Clock.system(ZoneOffset.UTC));
    }

    HighResolutionNanoClock(Clock baseUtcClock) {
        this.baseUtcClock = Objects.requireNonNull(baseUtcClock, "baseUtcClock cannot be null")
                .withZone(ZoneOffset.UTC);
        this.anchor = new AtomicReference<>(
                new ClockAnchor(toEpochNanos(this.baseUtcClock.instant()), System.nanoTime())
        );
    }

    @Override
    public ZoneId getZone() {
        return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
        return baseUtcClock.withZone(zone);
    }

    @Override
    public Instant instant() {
        long currentNanoTime = System.nanoTime();
        ClockAnchor currentAnchor = anchor.get();
        long predictedEpochNanos = currentAnchor.epochNanos() + (currentNanoTime - currentAnchor.nanoTime());
        Instant systemTime = baseUtcClock.instant();
        long systemEpochNanos = toEpochNanos(systemTime);
        if (Math.abs(systemEpochNanos - predictedEpochNanos) > MAX_SYSTEM_CLOCK_DRIFT_NANOS) {
            anchor.compareAndSet(currentAnchor, new ClockAnchor(systemEpochNanos, currentNanoTime));
            return systemTime;
        }
        return Instant.ofEpochSecond(
                Math.floorDiv(predictedEpochNanos, 1_000_000_000L),
                Math.floorMod(predictedEpochNanos, 1_000_000_000L)
        );
    }

    @Override
    public long millis() {
        return instant().toEpochMilli();
    }

    public long getNanoTimestamp() {
        return toEpochNanos(instant());
    }

    private long toEpochNanos(Instant instant) {
        return instant.getEpochSecond() * 1_000_000_000L + instant.getNano();
    }
}