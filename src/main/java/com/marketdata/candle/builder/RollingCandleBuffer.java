package com.marketdata.candle.builder;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.CandleKey;
import com.marketdata.candle.model.MutableCandleBucket;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.common.constants.MarketTimeConstants;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.LocalDate;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class RollingCandleBuffer {

    // (instrumentToken + bucketStart + timeFrame) -> Mutable Active Bucket
    private final Map<CandleKey, MutableCandleBucket> activeBuckets = new ConcurrentHashMap<>(8192);

    // Latest finalized closed candle per instrument token
    private final Map<Long, CandleBar> lastFinalizedCandles = new ConcurrentHashMap<>(4096);

    // Tracks latest cumulative day volume and IST trading date per instrument token for baseline carry-over
    private final Map<Long, Long> lastSessionCumulativeVolumes = new ConcurrentHashMap<>(4096);
    private final Map<Long, LocalDate> lastSessionDates = new ConcurrentHashMap<>(4096);

    public MutableCandleBucket getOrCreateBucket(
            long token,
            Instant bucketStart,
            Instant bucketEnd,
            TimeFrame timeFrame
    ) {
        CandleKey key = new CandleKey(token, bucketStart, timeFrame);
        return activeBuckets.computeIfAbsent(key, k -> {
            MutableCandleBucket newBucket = new MutableCandleBucket(token, bucketStart, bucketEnd, timeFrame);
            LocalDate bucketTradingDate = bucketStart.atZone(MarketTimeConstants.IST_ZONE_ID).toLocalDate();
            LocalDate recordedDate = lastSessionDates.get(token);

            if (bucketTradingDate.equals(recordedDate)) {
                Long priorCumulativeVolume = lastSessionCumulativeVolumes.get(token);
                if (priorCumulativeVolume != null && priorCumulativeVolume >= 0L) {
                    newBucket.seedBaselineVolume(priorCumulativeVolume);
                }
            } else if (recordedDate != null && bucketTradingDate.isAfter(recordedDate)) {
                // Day rollover: clear stale session volume baseline
                lastSessionCumulativeVolumes.remove(token);
                lastSessionDates.put(token, bucketTradingDate);
            }
            return newBucket;
        });
    }

    public void recordObservedCumulativeVolume(long token, Instant eventTime, Long cumulativeDayVolume) {
        if (cumulativeDayVolume == null || cumulativeDayVolume < 0L) {
            return;
        }
        LocalDate eventDate = eventTime.atZone(MarketTimeConstants.IST_ZONE_ID).toLocalDate();
        lastSessionDates.put(token, eventDate);
        lastSessionCumulativeVolumes.put(token, cumulativeDayVolume);
    }

    public Optional<MutableCandleBucket> getBucket(CandleKey key) {
        return Optional.ofNullable(activeBuckets.get(key));
    }

    public void archiveAndEvict(CandleKey key, CandleBar finalizedBar) {
        MutableCandleBucket removed = activeBuckets.remove(key);
        if (removed != null && removed.getLastDayVolume() >= 0L) {
            LocalDate barDate = finalizedBar.bucketStartTime().atZone(MarketTimeConstants.IST_ZONE_ID).toLocalDate();
            lastSessionDates.put(key.instrumentToken(), barDate);
            lastSessionCumulativeVolumes.put(key.instrumentToken(), removed.getLastDayVolume());
        }
        lastFinalizedCandles.put(key.instrumentToken(), finalizedBar);
    }

    public Optional<CandleBar> getLastFinalizedCandle(long token) {
        return Optional.ofNullable(lastFinalizedCandles.get(token));
    }

    public Map<CandleKey, MutableCandleBucket> getAllActiveBuckets() {
        return activeBuckets;
    }
}