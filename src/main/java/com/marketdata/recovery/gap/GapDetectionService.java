package com.marketdata.recovery.gap;

import com.marketdata.candle.builder.TimeFrameBucketResolver;
import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.historical.service.HistoricalDataService;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.instrument.resolver.InstrumentResolver;
import com.marketdata.publishing.service.MarketDataPublishingService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;

@Service
public class GapDetectionService {

    private static final Logger log = LoggerFactory.getLogger(GapDetectionService.class);
    private static final Duration MINIMUM_GAP_THRESHOLD = Duration.ofMinutes(1);

    private final HistoricalDataService historicalDataService;
    private final TimeFrameBucketResolver bucketResolver;
    private final InstrumentResolver instrumentResolver;
    private final MarketDataPublishingService publishingService;
    private final GapRepository gapRepository;

    public GapDetectionService(
            HistoricalDataService historicalDataService,
            TimeFrameBucketResolver bucketResolver,
            InstrumentResolver instrumentResolver,
            MarketDataPublishingService publishingService,
            GapRepository gapRepository
    ) {
        this.historicalDataService = historicalDataService;
        this.bucketResolver = bucketResolver;
        this.instrumentResolver = instrumentResolver;
        this.publishingService = publishingService;
        this.gapRepository = gapRepository;
    }

    public void detectAndRecoverGaps(
            Set<Long> activeTokens,
            Instant disconnectTime,
            Instant reconnectTime,
            String connectionId
    ) {
        if (disconnectTime == null || reconnectTime == null || !reconnectTime.isAfter(disconnectTime)) {
            return;
        }

        Duration outageDuration = Duration.between(disconnectTime, reconnectTime);
        if (outageDuration.compareTo(MINIMUM_GAP_THRESHOLD) < 0) {
            log.info("Outage duration on [{}] was {}s (< 60s). No 1m candle gap recovery required.",
                    connectionId, outageDuration.toSeconds());
            return;
        }

        Instant alignedStart = bucketResolver.resolveFloorBucket(disconnectTime, TimeFrame.ONE_MINUTE);
        Instant alignedEnd = bucketResolver.resolveFloorBucket(reconnectTime, TimeFrame.ONE_MINUTE);

        log.warn("INITIATING GAP RECOVERY on [{}]: Window [{} -> {}] across {} active tokens",
                connectionId, alignedStart, alignedEnd, activeTokens.size());

        for (Long token : activeTokens) {
            recoverTokenGap(token, alignedStart, alignedEnd, connectionId);
        }
    }

    public DataGapRecord recoverTokenGap(
            long instrumentToken,
            Instant gapStart,
            Instant gapEnd,
            String connectionId
    ) {
        UUID gapId = UUID.randomUUID();
        Instant detectedAt = Instant.now();

        boolean isDerivative = instrumentResolver.resolveByToken(instrumentToken)
                .map(Instrument::instrumentType)
                .map(t -> t == InstrumentType.FUT || t == InstrumentType.CE || t == InstrumentType.PE)
                .orElse(true);

        try {
            // Primary Path: Fetch authoritative 1-minute candles from Zerodha Kite Historical API
            List<CandleBar> recoveredBars = historicalDataService.fetchMissingGapSynchronously(
                    instrumentToken, gapStart, gapEnd, isDerivative
            );

            if (recoveredBars.stream().anyMatch(CandleBar::isSynthetic)) {
                throw new IllegalStateException(
                        "Kite historical gap recovery returned synthetic candles"
                );
            }

            for (CandleBar bar : recoveredBars) {
                publishingService.publishFinalizedCandle(bar, "gap-recovery-" + gapId);
            }

            DataGapRecord record = new DataGapRecord(
                    gapId,
                    instrumentToken,
                    connectionId,
                    gapStart,
                    gapEnd,
                    recoveredBars.size(),
                    RecoverySource.KITE_HISTORICAL_API,
                    GapStatus.RECOVERED_HISTORICAL,
                    null,
                    detectedAt,
                    Instant.now()
            );
            gapRepository.save(record);
            return record;

        } catch (Exception ex) {
            log.error("Kite historical gap recovery failed for token {}; leaving the gap unresolved",
                    instrumentToken, ex);

            DataGapRecord failedRecord = new DataGapRecord(
                    gapId,
                    instrumentToken,
                    connectionId,
                    gapStart,
                    gapEnd,
                    0,
                    RecoverySource.NONE,
                    GapStatus.FAILED,
                    ex.getMessage(),
                    detectedAt,
                    null
            );
            gapRepository.save(failedRecord);
            return failedRecord;
        }
    }
}