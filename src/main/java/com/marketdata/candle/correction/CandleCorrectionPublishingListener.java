package com.marketdata.candle.correction;

import com.marketdata.candle.model.CandleCorrectionRecord;
import com.marketdata.instrument.canonical.CanonicalInstrumentIdResolver;
import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.observability.logging.MdcLoggingContext;
import com.marketdata.observability.tracing.NumericTraceIdAllocator;
import com.marketdata.publishing.kafka.KafkaCandleCorrectionEventPublisher;
import com.marketdata.publishing.model.EventMetadata;
import com.marketdata.publishing.model.EventType;
import com.marketdata.publishing.model.MarketEventEnvelope;
import com.marketdata.publishing.schema.MarketEventSchemaRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

/**
 * Publishes {@link CandleCorrectionRecord} events to Kafka only after the correction's
 * database transaction has committed (G2/X2). {@link CandleCorrectionEngine} publishes
 * a Spring application event inside its {@code @Transactional} method; this listener is
 * invoked by Spring's transaction synchronization machinery strictly after commit,
 * which is stricter than the existing finalized-candle publish path
 * (plain {@code @EventListener}, no commit ordering guarantee) and avoids publishing a
 * correction that was never durably persisted.
 *
 * Residual risk (shared with the rest of S1, see ARCHITECTURE_GAP_ANALYSIS.md G3):
 * a process crash strictly between commit and this listener's Kafka publish can still
 * drop the correction event. A full transactional outbox would close that window but
 * is a larger, separately-scoped change; the correction's stable {@code correctionId}
 * is preserved in the published event so a future outbox/replay mechanism can detect
 * and resend without creating a duplicate.
 */
@Component
public class CandleCorrectionPublishingListener {

    private static final Logger log = LoggerFactory.getLogger(CandleCorrectionPublishingListener.class);

    private final KafkaCandleCorrectionEventPublisher correctionPublisher;
    private final MarketEventSchemaRegistry schemaRegistry;
    private final NumericTraceIdAllocator traceIdAllocator;
    private final CanonicalInstrumentIdResolver canonicalIdResolver;
    private final String instanceId;

    public CandleCorrectionPublishingListener(
            KafkaCandleCorrectionEventPublisher correctionPublisher,
            MarketEventSchemaRegistry schemaRegistry,
            NumericTraceIdAllocator traceIdAllocator,
            CanonicalInstrumentIdResolver canonicalIdResolver
    ) {
        this.correctionPublisher = correctionPublisher;
        this.schemaRegistry = schemaRegistry;
        this.traceIdAllocator = traceIdAllocator;
        this.canonicalIdResolver = canonicalIdResolver;
        this.instanceId = "market-data-service-" + System.getenv().getOrDefault("HOSTNAME", "node-1");
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void onCandleCorrectionCommitted(CandleCorrectionRecord record) {
        String traceId = resolveTraceId();
        String canonicalId = canonicalIdResolver.resolve(ProviderName.KITE, record.instrumentToken()).orElse(null);
        EventMetadata metadata = EventMetadata.create(
                EventType.CANDLE_CORRECTED,
                record.instrumentToken(),
                traceId,
                instanceId,
                canonicalId
        );

        MarketEventEnvelope<CandleCorrectionRecord> envelope = new MarketEventEnvelope<>(metadata, record);
        schemaRegistry.validateOrThrow(envelope);

        correctionPublisher.publish(envelope).whenComplete((receipt, ex) -> {
            if (ex != null) {
                log.error("Failed to publish committed candle correction {} for token {} at bucket {} after DB commit",
                        record.correctionId(), record.instrumentToken(), record.bucketStartTime(), ex);
                return;
            }
            log.info("Published candle correction {} for token {} ({}): topic={}, partition={}, offset={}",
                    record.correctionId(), record.instrumentToken(), record.timeFrame().getCode(),
                    receipt.topic(), receipt.partition(), receipt.offset());
        });
    }

    private String resolveTraceId() {
        String activeTraceId = MDC.get(MdcLoggingContext.KEY_TRACE_ID);
        return NumericTraceIdAllocator.isValid(activeTraceId) ? activeTraceId : traceIdAllocator.nextId();
    }
}
