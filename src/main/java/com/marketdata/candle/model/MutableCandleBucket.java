package com.marketdata.candle.model;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.NavigableMap;
import java.util.TreeMap;

public class MutableCandleBucket {

    private final long instrumentToken;
    private final Instant bucketStartTime;
    private final Instant bucketEndTime;
    private final TimeFrame timeFrame;

    private BigDecimal open;
    private BigDecimal high;
    private BigDecimal low;
    private BigDecimal close;

    private record ObservationOrder(Instant eventAt, Instant ingressAt, int admittedIndex)
            implements Comparable<ObservationOrder> {
        @Override
        public int compareTo(ObservationOrder other) {
            int eventComparison = eventAt.compareTo(other.eventAt);
            if (eventComparison != 0) return eventComparison;
            int ingressComparison = ingressAt.compareTo(other.ingressAt);
            if (ingressComparison != 0) return ingressComparison;
            return Integer.compare(admittedIndex, other.admittedIndex);
        }
    }

    private ObservationOrder firstPrice;
    private ObservationOrder lastPrice;
    private ObservationOrder lastOpenInterest;
    private final NavigableMap<ObservationOrder, Long> cumulativeVolumes = new TreeMap<>();
    private Long baselineVolume;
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
        if (this.baselineVolume == null && previousCumulativeVolume >= 0L) {
            replaceBaselineVolume(previousCumulativeVolume);
        }
    }

    public synchronized void replaceBaselineVolume(long previousCumulativeVolume) {
        if (closed || previousCumulativeVolume < 0L) return;
        if (!cumulativeVolumes.isEmpty()) {
            Long firstVolume = cumulativeVolumes.firstEntry().getValue();
            barVolume += positiveDelta(previousCumulativeVolume, firstVolume)
                    - positiveDelta(baselineVolume, firstVolume);
        }
        baselineVolume = previousCumulativeVolume;
    }

    public synchronized void updateWithTick(BigDecimal price, Long cumulativeDayVolume, Long openInterest) {
        if (!tryUpdateWithTick(price, cumulativeDayVolume, openInterest, bucketStartTime, bucketStartTime)) {
            throw new IllegalStateException("Attempted to update a closed candle bucket: " + bucketStartTime);
        }
    }

    public synchronized boolean tryUpdateWithTick(BigDecimal price, Long cumulativeDayVolume, Long openInterest,
                                                  Instant eventAt, Instant ingressAt) {
        if (closed) return false;

        // Provider exchange time may tie within a second. Use observed ingress order,
        // then the instrument lane's admission order if ingress clocks also tie.
        var order = new ObservationOrder(eventAt, ingressAt, tickCount);
        if (firstPrice == null || order.compareTo(firstPrice) < 0) {
            open = price;
            firstPrice = order;
        }
        if (lastPrice == null || order.compareTo(lastPrice) > 0) {
            close = price;
            lastPrice = order;
        }
        high = high == null ? price : high.max(price);
        low = low == null ? price : low.min(price);

        if (cumulativeDayVolume != null && cumulativeDayVolume >= 0) {
            var previous = cumulativeVolumes.lowerEntry(order);
            var next = cumulativeVolumes.higherEntry(order);
            Long before = previous == null ? baselineVolume : previous.getValue();
            Long after = next == null ? null : next.getValue();
            // Inserting a delayed observation replaces the single surrounding delta.
            barVolume += positiveDelta(before, cumulativeDayVolume)
                    + positiveDelta(cumulativeDayVolume, after) - positiveDelta(before, after);
            cumulativeVolumes.put(order, cumulativeDayVolume);
        }

        if (openInterest != null && openInterest >= 0
                && (lastOpenInterest == null || order.compareTo(lastOpenInterest) > 0)) {
            latestOpenInterest = openInterest;
            lastOpenInterest = order;
        }
        tickCount++;
        return true;
    }

    private static long positiveDelta(Long before, Long after) {
        return before != null && after != null && after >= before ? after - before : 0L;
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
    public synchronized long getLastDayVolume() {
        var last = cumulativeVolumes.lastEntry();
        return last != null ? last.getValue() : baselineVolume != null ? baselineVolume : -1L;
    }
}