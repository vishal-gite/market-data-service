package com.marketdata.common.time;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertTrue;

class HighResolutionNanoClockTest {

    @Test
    void resynchronizesWhenSystemClockJumps() {
        Instant initialTime = Instant.parse("2026-11-11T08:00:00Z");
        AdjustableClock systemClock = new AdjustableClock(initialTime);
        HighResolutionNanoClock clock = new HighResolutionNanoClock(systemClock);
        Instant beforeCorrection = clock.instant();

        Instant correctedTime = initialTime.plusSeconds(3600);
        systemClock.setInstant(correctedTime);

        Instant afterCorrection = clock.instant();

        assertTrue(afterCorrection.isAfter(beforeCorrection));
        assertTrue(afterCorrection.equals(correctedTime) || afterCorrection.isAfter(correctedTime));
    }

    private static final class AdjustableClock extends Clock {
        private final AtomicReference<Instant> instant;

        private AdjustableClock(Instant initialInstant) {
            this.instant = new AtomicReference<>(initialInstant);
        }

        private void setInstant(Instant instant) {
            this.instant.set(instant);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return instant.get();
        }
    }
}
