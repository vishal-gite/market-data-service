package com.marketdata.historical.archive;

import com.marketdata.historical.model.HistoricalCandleRecord;
import com.marketdata.instrument.canonical.CanonicalInstrument;
import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.CanonicalInstrumentRepository;
import com.marketdata.instrument.canonical.ProviderName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/**
 * Publishes persisted historical candles onto the Kafka historical/archive topic
 * that feeds the Phase 7 Flink -&gt; Parquet -&gt; Iceberg -&gt; Garage data-lake pipeline.
 *
 * <p><b>Must not synchronously depend on the data-lake pipeline (Phase 7 mandate
 * section 1):</b> every publish is fire-and-forget over the existing async
 * {@code KafkaTemplate}; a publish failure is never thrown back into
 * {@link com.marketdata.historical.backfill.BackfillWorker}'s chunk loop. Losing an
 * archive-event publish never fails, retries synchronously, or blocks a backfill
 * job — but (G1 remediation) a genuine Kafka-send failure is no longer simply
 * logged and forgotten: the fully-constructed event is durably spooled via
 * {@link HistoricalArchiveSpooler} and later retried by
 * {@link HistoricalArchiveSpoolReplayEngine}, mirroring the same spool/replay
 * pattern already proven for live ticks ({@code FallbackDiskSpooler}/
 * {@code SpoolReplayEngine}). The "no canonical mapping yet" skip case is
 * deliberately NOT spooled here: it is not a publish failure, it is a day-to-day
 * expected state (mapping arrives later) and TimescaleDB already retains the
 * candle as the durable source of record for it.</p>
 */
@Component
public class HistoricalArchiveEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(HistoricalArchiveEventPublisher.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String archiveTopic;
    private final CanonicalInstrumentMappingService mappingService;
    private final CanonicalInstrumentRepository canonicalInstrumentRepository;
    private final HistoricalArchiveSpooler spooler;

    public HistoricalArchiveEventPublisher(
            @Qualifier("durableKafkaTemplate") KafkaTemplate<String, Object> kafkaTemplate,
            com.marketdata.config.kafka.KafkaTopicProperties topicProperties,
            CanonicalInstrumentMappingService mappingService,
            CanonicalInstrumentRepository canonicalInstrumentRepository,
            HistoricalArchiveSpooler spooler
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.archiveTopic = topicProperties.historicalArchive();
        this.mappingService = mappingService;
        this.canonicalInstrumentRepository = canonicalInstrumentRepository;
        this.spooler = spooler;
    }

    /**
     * Publishes one persisted historical candle for data-lake archival. Safe to call
     * from the backfill hot path: never throws, never blocks on a Kafka ack.
     */
    public void publishCandle(HistoricalCandleRecord candle, UUID sourceJobId, UUID sourceChunkId) {
        try {
            ProviderName provider = ProviderName.valueOf(candle.sourceProvider());
            Optional<UUID> canonicalId = mappingService.resolveCanonicalId(
                    provider, String.valueOf(candle.instrumentToken()), Instant.now());

            if (canonicalId.isEmpty()) {
                log.warn("Skipping data-lake archive publish for provider={} token={}: no canonical mapping resolved. "
                                + "Never fabricating identity; candle remains durable in TimescaleDB and can be "
                                + "re-published once the mapping exists.",
                        provider, candle.instrumentToken());
                return;
            }

            Optional<CanonicalInstrument> canonicalInstrument = canonicalInstrumentRepository.findById(canonicalId.get());
            if (canonicalInstrument.isEmpty()) {
                log.warn("Skipping data-lake archive publish: mapping resolved to canonical id {} but no canonical "
                        + "instrument row exists for it (provider={}, token={}).",
                        canonicalId.get(), provider, candle.instrumentToken());
                return;
            }

            CanonicalInstrument instrument = canonicalInstrument.get();
            HistoricalArchiveRecord event = new HistoricalArchiveRecord(
                    HistoricalArchiveRecord.CURRENT_SCHEMA_VERSION,
                    UUID.randomUUID(),
                    instrument.canonicalInstrumentId().toString(),
                    provider.name(),
                    candle.instrumentToken(),
                    instrument.exchange(),
                    instrument.segment(),
                    instrument.tradingSymbol(),
                    candle.interval().name(),
                    candle.bucketStartTime(),
                    candle.bucketEndTime(),
                    candle.open(),
                    candle.high(),
                    candle.low(),
                    candle.close(),
                    candle.volume(),
                    candle.openInterest(),
                    sourceJobId,
                    sourceChunkId,
                    Instant.now(),
                    HistoricalArchiveRecord.SOURCE_SYSTEM_HISTORICAL_BACKFILL
            );

            kafkaTemplate.send(archiveTopic, instrument.canonicalInstrumentId().toString(), event)
                    .whenComplete((result, ex) -> {
                        if (ex != null) {
                            boolean spooled = spooler.spool(event);
                            if (spooled) {
                                log.error("Failed to publish historical archive event for canonical instrument {} "
                                                + "(job={}, chunk={}); durably spooled to disk for retry by "
                                                + "HistoricalArchiveSpoolReplayEngine.",
                                        instrument.canonicalInstrumentId(), sourceJobId, sourceChunkId, ex);
                            } else {
                                log.error("CRITICAL: failed to publish historical archive event for canonical "
                                                + "instrument {} (job={}, chunk={}) AND the fallback disk spool also "
                                                + "failed. Data-lake archival for this candle will be permanently "
                                                + "missing; TimescaleDB remains the durable source of record.",
                                        instrument.canonicalInstrumentId(), sourceJobId, sourceChunkId, ex);
                            }
                        }
                    });
        } catch (Exception e) {
            // Defensive catch-all: a data-lake publishing problem must never propagate into
            // the backfill chunk loop and fail an otherwise-successful historical fetch.
            log.error("Unexpected error publishing historical archive event for token={} job={} chunk={}",
                    candle.instrumentToken(), sourceJobId, sourceChunkId, e);
        }
    }
}
