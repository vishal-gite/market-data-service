package com.marketdata.candle.builder;

import com.marketdata.candle.model.TimeFrame;
import org.springframework.stereotype.Component;

import java.time.Instant;

@Component
public class TimeFrameBucketResolver {

    /**
     * Snaps an arbitrary exchange timestamp to the standard floor boundary of a given TimeFrame.
     * Example: 09:15:34.250 on 1m -> 09:15:00.000 UTC
     */
    public Instant resolveFloorBucket(Instant timestamp, TimeFrame timeFrame) {
        long epochSeconds = timestamp.getEpochSecond();
        long frameSeconds = timeFrame.getSeconds();
        long floorSeconds = (epochSeconds / frameSeconds) * frameSeconds;
        return Instant.ofEpochSecond(floorSeconds);
    }

    public Instant resolveCeilingBucket(Instant timestamp, TimeFrame timeFrame) {
        Instant floor = resolveFloorBucket(timestamp, timeFrame);
        return floor.plus(timeFrame.getDuration());
    }

    public boolean isSameBucket(Instant t1, Instant t2, TimeFrame timeFrame) {
        return resolveFloorBucket(t1, timeFrame).equals(resolveFloorBucket(t2, timeFrame));
    }
}