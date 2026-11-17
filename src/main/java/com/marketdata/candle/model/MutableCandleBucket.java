package com.marketdata.candle.model;

import java.math.BigDecimal;
import java.time.Instant;

public class MutableCandleBucket {

    private final long instrumentToken;
    private final Instant bucketStartTime;
    private final Instant bucketEndTime;
    private final TimeFrame timeFrame;

    private BigDecimal open;
    private BigDecimal high;
    private BigDecimal low;
    private BigDecimal close;

    private long startingDayVolume = -1L;
    private long lastDayVolume = -1L;
    private long barVolume = 0L;
    private long latestOpenInterest = 0L;
    private int tickCount = 0;

    private boolean closed = false;

    public MutableCandleBucket(long instrumentToken, Instant bucketStartTime, Instant bucketEndTime, TimeFrame timeFrame) {
        this.instrumentToken = instrumentToken;
        this.bucketStartTime = bucketStartTime;
        this.bucketEndTime = bucketEndTime;
        this.timeFrame = timeFrame;
    }

    /**
     * Optional baseline seeding from previous bucket's closing cumulative volume
     * so volume traded between bucket boundary and first tick is not lost.
     */
    public synchronized void seedBaselineVolume(long previousCumulativeVolume) {
        if (this.startingDayVolume == -1L && previousCumulativeVolume >= 0L) {
            this.startingDayVolume = previousCumulativeVolume;
            this.lastDayVolume = previousCumulativeVolume;
        }
    }

    public synchronized void updateWithTick(BigDecimal price, Long cumulativeDayVolume, Long openInterest) {
        if (!tryUpdateWithTick(price, cumulativeDayVolume, openInterest)) {
            throw new IllegalStateException("Attempted to update a closed candle bucket: " + bucketStartTime);
        }
    }

    public synchronized boolean tryUpdateWithTick(BigDecimal price, Long cumulativeDayVolume, Long openInterest) {
        if (closed) {
            return false;
        }

        // 1. OHLC Price updates
        if (this.open == null) {
            this.open = price;
            this.high = price;
            this.low = price;
            this.close = price;
        } else {
            if (price.compareTo(this.high) > 0) {
                this.high = price;
            }
            if (price.compareTo(this.low) < 0) {
                this.low = price;
            }
            this.close = price;
        }

        // 2. Cumulative Volume Delta Calculation (V_interval = sum of positive deltas)
        if (cumulativeDayVolume != null && cumulativeDayVolume >= 0L) {
            if (this.startingDayVolume == -1L) {
                this.startingDayVolume = cumulativeDayVolume;
                this.lastDayVolume = cumulativeDayVolume;
            } else if (cumulativeDayVolume >= this.lastDayVolume) {
                long delta = cumulativeDayVolume - this.lastDayVolume;
                this.barVolume += delta;
                this.lastDayVolume = cumulativeDayVolume;
            } else {
                // Exchange session reset or counter rollover: reset baseline without corrupting accumulated barVolume
                this.startingDayVolume = cumulativeDayVolume;
                this.lastDayVolume = cumulativeDayVolume;
            }
        }

        // 3. Open Interest update
        if (openInterest != null && openInterest >= 0L) {
            this.latestOpenInterest = openInterest;
        }

        this.tickCount++;
        return true;
    }

    public synchronized CandleBar toImmutable(boolean markClosed) {
        if (markClosed) {
            this.closed = true;
        }

        BigDecimal safeOpen = this.open != null ? this.open : BigDecimal.ZERO;
        BigDecimal safeHigh = this.high != null ? this.high : safeOpen;
        BigDecimal safeLow = this.low != null ? this.low : safeOpen;
        BigDecimal safeClose = this.close != null ? this.close : safeOpen;

        // FIXED: 13th parameter in CandleBar is 'isSynthetic'.
        // A bucket built from real ticks (tickCount > 0) is NOT synthetic (false).
        boolean syntheticFlag = (this.tickCount == 0);

        return new CandleBar(
                this.instrumentToken,
                this.bucketStartTime,
                this.bucketEndTime,
                this.timeFrame,
                safeOpen,
                safeHigh,
                safeLow,
                safeClose,
                this.barVolume,
                this.latestOpenInterest,
                this.tickCount,
                this.closed,
                syntheticFlag,
                Instant.now()
        );
    }

    public long getInstrumentToken() { return instrumentToken; }
    public Instant getBucketStartTime() { return bucketStartTime; }
    public Instant getBucketEndTime() { return bucketEndTime; }
    public TimeFrame getTimeFrame() { return timeFrame; }
    public synchronized boolean isClosed() { return closed; }
    public synchronized int getTickCount() { return tickCount; }
    public synchronized BigDecimal getClose() { return close; }
    public synchronized long getLatestOpenInterest() { return latestOpenInterest; }
    public synchronized long getLastDayVolume() { return lastDayVolume; }
}