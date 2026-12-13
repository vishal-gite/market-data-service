package com.marketdata.candle.scheduler;

import com.marketdata.candle.aggregator.CandleAggregator;
import com.marketdata.candle.builder.TimeFrameBucketResolver;
import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.candle.repository.CandleRepository;
import com.marketdata.recovery.checkpoint.CheckpointManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Instant;
import java.util.List;

@Component
@ConditionalOnProperty(prefix = "marketdata.live", name = "role", havingValue = "GATEWAY", matchIfMissing = true)
public class CandleWatermarkScheduler {

    private static final Logger log = LoggerFactory.getLogger(CandleWatermarkScheduler.class);

    private final CandleAggregator candleAggregator;
    private final CandleRepository candleRepository;
    private final TimeFrameBucketResolver bucketResolver;
    private final CheckpointManager checkpointManager;
    private final Clock clock;

    public CandleWatermarkScheduler(
            CandleAggregator candleAggregator,
            CandleRepository candleRepository,
            TimeFrameBucketResolver bucketResolver,
            CheckpointManager checkpointManager,
            Clock clock
    ) {
        this.candleAggregator = candleAggregator;
        this.candleRepository = candleRepository;
        this.bucketResolver = bucketResolver;
        this.checkpointManager = checkpointManager;
        this.clock = clock;
    }

    /**
     * Executes exactly at 1 second past every minute, every hour, every day (Task 2.10). The
     * schedule previously ran only weekdays 09:00-15:59 IST, which never swept buckets
     * accumulated during special trading sessions outside that window (e.g. Diwali Muhurat
     * trading ~18:00-19:15 IST, or a weekend DR/contingency drill) -- those buckets sat unflushed
     * in memory until the next weekday's first sweep, up to a full day late. finalizeClosedBuckets
     * is already time/session-agnostic (it only acts on buckets whose end has actually passed), so
     * broadening the trigger window is sufficient; outside trading hours the active-bucket map is
     * empty and the sweep is a no-op.
     * Fixed Cron format: second minute hour day-of-month month day-of-week
     */
    @Scheduled(cron = "1 * * * * *", zone = "Asia/Kolkata")
    public void runOneMinuteWatermarkSweep() {
        Instant now = clock.instant();
        Instant currentFloor = bucketResolver.resolveFloorBucket(now, TimeFrame.ONE_MINUTE);

        // Watermark: All candles strictly before current minute floor are sealed
        List<CandleBar> finalizedBars = candleAggregator.finalizeClosedBuckets(currentFloor, TimeFrame.ONE_MINUTE);

        if (!finalizedBars.isEmpty()) {
            candleRepository.upsertBatch(finalizedBars);
            log.info("Persisted {} finalized 1m candles into TimescaleDB", finalizedBars.size());
            // Checkpoint may only advance past candle buckets confirmed durable; the upsert above just
            // committed, so it is now safe to record candle-bucket progress for these bars. Finalized
            // bars are already evicted from the in-memory buffer by finalizeClosedBuckets(), so if the
            // upsert above had thrown, this line would not run and the checkpoint would correctly stay
            // behind, allowing startup gap recovery to re-derive the bucket from durably persisted ticks.
            for (CandleBar bar : finalizedBars) {
                checkpointManager.recordCandleProgress(bar);
            }
        }
    }
}