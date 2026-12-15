package com.marketdata.historical.derivation;

import com.marketdata.calendar.resolver.MarketSessionResolver;
import com.marketdata.candle.model.CandleCorrectionRecord;
import com.marketdata.historical.dataset.StaleCandlePartitionService;
import com.marketdata.publishing.model.MarketEventEnvelope;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.time.LocalDate;
import java.time.ZoneId;

/**
 * Batch 5.3 (closes G5 per {@code PHASE_5_TARGET_ARCHITECTURE.md}): consumes {@code
 * marketdata.candles.corrected} and marks the affected Iceberg dataset partition
 * (instrument/tradingDate/timeframe) stale via the existing rem-4.5 {@link
 * StaleCandlePartitionService}, so {@link StalePartitionReprocessingScheduler} picks it up for
 * automatic reprocessing. This consumer does not itself touch the correction engine or the
 * correction outbox (rem-4.1) -- it is purely an additive downstream reader of the already
 * durably-published correction event, per the explicit "RETAIN, INTRODUCE NEW CONSUMER" decision
 * in the target architecture doc.
 *
 * <p>The archive partition key is the 1-minute timeframe ({@code "1m"}). A base-minute
 * correction invalidates the archive inputs, and the derived
 * 3m/5m/10m/15m/30m/1h/1d timeframes for that instrument/date are all re-derived together as one
 * unit by {@link StalePartitionReprocessingScheduler} from the corrected 1m data. Live rollup
 * revisions already have a base-minute change driving the applicable archive derivation.</p>
 */
@Component
public class CandleCorrectionReconciliationConsumer {

    private static final Logger log = LoggerFactory.getLogger(CandleCorrectionReconciliationConsumer.class);
    private static final String BASE_TIMEFRAME_CODE = "1m";

    private final StaleCandlePartitionService staleCandlePartitionService;

    public CandleCorrectionReconciliationConsumer(StaleCandlePartitionService staleCandlePartitionService) {
        this.staleCandlePartitionService = staleCandlePartitionService;
    }

    @SuppressWarnings("unchecked")
    @KafkaListener(
            topics = "${marketdata.topics.candles-corrected:marketdata.candles.corrected}",
            containerFactory = "correctionReconciliationContainerFactory"
    )
    public void onCorrection(ConsumerRecord<String, Object> record, Acknowledgment acknowledgment) {
        try {
            Object value = record.value();
            if (!(value instanceof MarketEventEnvelope<?> envelope) || !(envelope.payload() instanceof CandleCorrectionRecord correction)) {
                log.warn("Correction reconciliation consumer received an unexpected payload shape at offset {}; "
                        + "skipping (acked, not retried -- a malformed/unknown-shape record cannot become valid on "
                        + "retry).", record.offset());
                acknowledgment.acknowledge();
                return;
            }

            if ("COMMITTED_TICK_RECONSTRUCTION".equals(correction.reason())
                    && correction.timeFrame() != com.marketdata.candle.model.TimeFrame.ONE_MINUTE) {
                acknowledgment.acknowledge();
                return;
            }
            LocalDate tradingDate = correction.bucketStartTime().atZone(MarketSessionResolver.IST_ZONE).toLocalDate();
            staleCandlePartitionService.markStale(correction.instrumentToken(), tradingDate, BASE_TIMEFRAME_CODE,
                    correction.correctionId().toString());

            log.info("Marked stale partition instrumentToken={} tradingDate={} (correctionId={}, sequence={})",
                    correction.instrumentToken(), tradingDate, correction.correctionId(),
                    correction.correctionSequence());
            acknowledgment.acknowledge();
        } catch (RuntimeException e) {
            // Deliberately NOT acknowledged: upsertMarkStale's durable per-event-id ledger
            // (rem-4.5) makes redelivery of the same correction event after a transient failure
            // here (e.g. a momentary DB outage) a safe no-op, so letting Kafka redeliver on the
            // next poll is the correct recovery path rather than silently dropping the event.
            log.error("Failed to mark stale partition for correction at offset {}; will be redelivered: {}",
                    record.offset(), e.getMessage(), e);
            throw e;
        }
    }
}
