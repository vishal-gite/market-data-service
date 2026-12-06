package com.marketdata.historical.archive;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.CandleCorrectionRecord;
import com.marketdata.historical.model.HistoricalCandleRecord;
import com.marketdata.instrument.canonical.CanonicalInstrument;
import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.CanonicalInstrumentRepository;
import com.marketdata.instrument.canonical.LiveMarketDataProvider;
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
    private final LiveMarketDataProvider liveProvider;
    private final HistoricalArchivePublicationTracker publicationTracker;

    public HistoricalArchiveEventPublisher(
            @Qualifier("durableKafkaTemplate") KafkaTemplate<String, Object> kafkaTemplate,
            com.marketdata.config.kafka.KafkaTopicProperties topicProperties,
            CanonicalInstrumentMappingService mappingService,
            CanonicalInstrumentRepository canonicalInstrumentRepository,
            HistoricalArchiveSpooler spooler,
            LiveMarketDataProvider liveProvider
    ) {
        this(kafkaTemplate, topicProperties, mappingService, canonicalInstrumentRepository, spooler, liveProvider, null);
    }

    /**
     * Full constructor additionally accepting the Task 1.6 archive-publication-outcome
     * tracker. {@code null} is accepted (every pre-existing constructor/test above) and simply
     * skips counter tracking -- {@code DatasetManifestService} then reports archive-publication
     * status as unavailable rather than fabricating zero counts.
     *
     * <p>Part 1 residual remediation (item 9): explicitly marked {@code @Autowired} so Spring's
     * constructor selection is unambiguous by declaration, not merely by the (correct, but
     * implicit) "greediest fully-satisfiable constructor wins" resolution rule.
     */
    @org.springframework.beans.factory.annotation.Autowired
    public HistoricalArchiveEventPublisher(
            @Qualifier("durableKafkaTemplate") KafkaTemplate<String, Object> kafkaTemplate,
            com.marketdata.config.kafka.KafkaTopicProperties topicProperties,
            CanonicalInstrumentMappingService mappingService,
            CanonicalInstrumentRepository canonicalInstrumentRepository,
            HistoricalArchiveSpooler spooler,
            LiveMarketDataProvider liveProvider,
            HistoricalArchivePublicationTracker publicationTracker
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.archiveTopic = topicProperties.historicalArchive();
        this.mappingService = mappingService;
        this.canonicalInstrumentRepository = canonicalInstrumentRepository;
        this.spooler = spooler;
        this.liveProvider = liveProvider;
        this.publicationTracker = publicationTracker;
    }

    /**
     * Publishes one persisted historical candle for data-lake archival. Safe to call
     * from the backfill hot path: never throws, never blocks on a Kafka ack.
     */
    public void publishCandle(HistoricalCandleRecord candle, UUID sourceJobId, UUID sourceChunkId) {
        try {
            ProviderName provider = ProviderName.valueOf(candle.sourceProvider());
            Optional<UUID> canonicalId = mappingService.resolveCanonicalId(
                    provider, String.valueOf(candle.instrumentToken()), candle.bucketStartTime());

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
                    HistoricalArchiveRecord.SOURCE_SYSTEM_HISTORICAL_BACKFILL,
                    0
            );

            send(event, instrument.canonicalInstrumentId().toString(), sourceJobId, sourceChunkId);
        } catch (Exception e) {
            // Defensive catch-all: a data-lake publishing problem must never propagate into
            // the backfill chunk loop and fail an otherwise-successful historical fetch.
            log.error("Unexpected error publishing historical archive event for token={} job={} chunk={}",
                    candle.instrumentToken(), sourceJobId, sourceChunkId, e);
        }
    }

    /**
     * Publishes a live-path corrected candle for data-lake archival (Phase 5.2, closing the
     * gap identified in {@code PHASE_5_2_DATA_CONSISTENCY_CORRECTIONS.md} section 0: prior to
     * this method, {@link #publishCandle} was only ever invoked from the historical backfill
     * path, so live-ingested corrections never reached Iceberg at all).
     *
     * <p>Reuses the exact same canonical-identity-as-of-{@code bucketStartTime} resolution and
     * fire-and-forget spool/replay guarantees as {@link #publishCandle}. There is no real
     * backfill job/chunk behind a live correction, so {@link HistoricalArchiveRecord#sourceJobId}
     * uses the fixed {@link HistoricalArchiveRecord#LIVE_CORRECTION_PSEUDO_JOB_ID} sentinel and
     * {@code sourceChunkId} carries the correction's own stable {@code correctionId} for
     * traceability back to {@code candle_corrections}.</p>
     *
     * <p>Must be called only after the correction's database transaction has committed -- see
     * {@code CandleCorrectionPublishingListener}, an {@code AFTER_COMMIT} listener.</p>
     */
    public void publishCorrectedCandle(CandleBar correctedCandle, CandleCorrectionRecord correctionRecord) {
        UUID sourceJobId = HistoricalArchiveRecord.LIVE_CORRECTION_PSEUDO_JOB_ID;
        UUID sourceChunkId = correctionRecord.correctionId();
        try {
            ProviderName provider = liveProvider.current();
            Optional<UUID> canonicalId = mappingService.resolveCanonicalId(
                    provider, String.valueOf(correctedCandle.instrumentToken()), correctedCandle.bucketStartTime());

            if (canonicalId.isEmpty()) {
                log.warn("Skipping data-lake archive publish for corrected candle token={}: no canonical mapping "
                                + "resolved. Never fabricating identity; correction remains durable in TimescaleDB.",
                        correctedCandle.instrumentToken());
                return;
            }

            Optional<CanonicalInstrument> canonicalInstrument = canonicalInstrumentRepository.findById(canonicalId.get());
            if (canonicalInstrument.isEmpty()) {
                log.warn("Skipping corrected-candle archive publish: mapping resolved to canonical id {} but no "
                                + "canonical instrument row exists for it (token={}).",
                        canonicalId.get(), correctedCandle.instrumentToken());
                return;
            }

            CanonicalInstrument instrument = canonicalInstrument.get();
            HistoricalArchiveRecord event = new HistoricalArchiveRecord(
                    HistoricalArchiveRecord.CURRENT_SCHEMA_VERSION,
                    UUID.randomUUID(),
                    instrument.canonicalInstrumentId().toString(),
                    provider.name(),
                    correctedCandle.instrumentToken(),
                    instrument.exchange(),
                    instrument.segment(),
                    instrument.tradingSymbol(),
                    correctedCandle.timeFrame().name(),
                    correctedCandle.bucketStartTime(),
                    correctedCandle.bucketEndTime(),
                    correctedCandle.open(),
                    correctedCandle.high(),
                    correctedCandle.low(),
                    correctedCandle.close(),
                    correctedCandle.volume(),
                    correctedCandle.openInterest(),
                    sourceJobId,
                    sourceChunkId,
                    Instant.now(),
                    HistoricalArchiveRecord.SOURCE_SYSTEM_LIVE_CORRECTION,
                    correctionRecord.correctionSequence()
            );

            send(event, instrument.canonicalInstrumentId().toString(), sourceJobId, sourceChunkId);
        } catch (Exception e) {
            log.error("Unexpected error publishing corrected-candle archive event for token={} correctionId={}",
                    correctedCandle.instrumentToken(), sourceChunkId, e);
        }
    }

    /**
     * Publishes a normal (non-corrected) completed live candle for data-lake archival.
     *
     * <p>Prior to this method, {@link #publishCandle} (historical backfill) and
     * {@link #publishCorrectedCandle} (live corrections) were the only routes into the
     * data-lake archive; a completed live candle that was never subsequently corrected had
     * no archival path at all and would never reach Iceberg/the bounded Flink derivation
     * job. This closes that gap, reusing the exact same canonical-identity-as-of-{@code
     * bucketStartTime} resolution and fire-and-forget spool/replay guarantees.</p>
     *
     * <p>There is no backfill job/chunk or correction behind a normal live close, so
     * {@link HistoricalArchiveRecord#sourceJobId} uses the fixed
     * {@link HistoricalArchiveRecord#LIVE_NORMAL_PSEUDO_JOB_ID} sentinel and {@code
     * sourceChunkId} is a fresh random id (no stable natural key exists for a one-off
     * normal close the way a correction has {@code correctionId}).</p>
     *
     * <p>Must be called only after the candle's own TimescaleDB persistence has committed,
     * mirroring the "persistence before publication" rule already enforced by the caller.</p>
     */
    public void publishNormalLiveCandle(CandleBar closedCandle) {
        UUID sourceJobId = HistoricalArchiveRecord.LIVE_NORMAL_PSEUDO_JOB_ID;
        UUID sourceChunkId = UUID.randomUUID();
        try {
            ProviderName provider = liveProvider.current();
            Optional<UUID> canonicalId = mappingService.resolveCanonicalId(
                    provider, String.valueOf(closedCandle.instrumentToken()), closedCandle.bucketStartTime());

            if (canonicalId.isEmpty()) {
                log.warn("Skipping data-lake archive publish for normal live candle token={}: no canonical mapping "
                                + "resolved. Never fabricating identity; candle remains durable in TimescaleDB and "
                                + "can be re-published once the mapping exists.",
                        closedCandle.instrumentToken());
                return;
            }

            Optional<CanonicalInstrument> canonicalInstrument = canonicalInstrumentRepository.findById(canonicalId.get());
            if (canonicalInstrument.isEmpty()) {
                log.warn("Skipping normal-live-candle archive publish: mapping resolved to canonical id {} but no "
                                + "canonical instrument row exists for it (token={}).",
                        canonicalId.get(), closedCandle.instrumentToken());
                return;
            }

            CanonicalInstrument instrument = canonicalInstrument.get();
            HistoricalArchiveRecord event = new HistoricalArchiveRecord(
                    HistoricalArchiveRecord.CURRENT_SCHEMA_VERSION,
                    UUID.randomUUID(),
                    instrument.canonicalInstrumentId().toString(),
                    provider.name(),
                    closedCandle.instrumentToken(),
                    instrument.exchange(),
                    instrument.segment(),
                    instrument.tradingSymbol(),
                    closedCandle.timeFrame().name(),
                    closedCandle.bucketStartTime(),
                    closedCandle.bucketEndTime(),
                    closedCandle.open(),
                    closedCandle.high(),
                    closedCandle.low(),
                    closedCandle.close(),
                    closedCandle.volume(),
                    closedCandle.openInterest(),
                    sourceJobId,
                    sourceChunkId,
                    Instant.now(),
                    HistoricalArchiveRecord.SOURCE_SYSTEM_LIVE_NORMAL,
                    0
            );

            send(event, instrument.canonicalInstrumentId().toString(), sourceJobId, sourceChunkId);
        } catch (Exception e) {
            log.error("Unexpected error publishing normal-live-candle archive event for token={}",
                    closedCandle.instrumentToken(), e);
        }
    }

    private void send(HistoricalArchiveRecord event, String canonicalInstrumentId, UUID sourceJobId, UUID sourceChunkId) {
        // Task 1.6: only the historical-backfill path's sourceJobId references a real
        // historical_backfill_jobs row; live-correction/live-normal pseudo job ids must never
        // be passed to the tracker (there is no row for repository increments to affect).
        boolean trackable = publicationTracker != null
                && HistoricalArchiveRecord.SOURCE_SYSTEM_HISTORICAL_BACKFILL.equals(event.sourceSystem());
        if (trackable) {
            publicationTracker.recordAttempted(sourceJobId);
        }
        // Part 1 residual remediation (item 7): write a durable, recoverable archival-intent
        // record to disk BEFORE attempting the Kafka send, not only as a failure-callback
        // fallback. Without this write-ahead step, a JVM crash anywhere between the
        // candle's TimescaleDB commit and a confirmed Kafka ack (including a crash during
        // the send itself, before this callback could ever run) permanently loses the
        // archival intent for that specific candle with no recovery path -- TimescaleDB
        // remains durable, but the data-lake archive copy would be silently missing
        // forever. spoolPending() failing is itself only logged (never blocks the publish
        // attempt), consistent with this publisher's "never fail the caller" contract.
        boolean spooledAhead = spooler.spoolPending(event);
        if (!spooledAhead) {
            log.error("CRITICAL: failed to durably write-ahead the archival intent for historical archive "
                            + "record {} (canonical instrument {}, job={}, chunk={}) before attempting Kafka "
                            + "publish; a crash before a confirmed Kafka ack would permanently lose this "
                            + "candle's data-lake archival (TimescaleDB remains the durable source of record).",
                    event.recordId(), canonicalInstrumentId, sourceJobId, sourceChunkId);
        }
        kafkaTemplate.send(archiveTopic, canonicalInstrumentId, event)
                    .whenComplete((result, ex) -> {
                        if (ex != null) {
                            // Already durably spooled ahead of this attempt (unless the write-ahead
                            // itself failed, in which case we still try once more here as a last resort).
                            boolean spooled = spooledAhead || spooler.spool(event);
                            if (spooled) {
                                log.error("Failed to publish historical archive event for canonical instrument {} "
                                                + "(job={}, chunk={}); durably spooled to disk for retry by "
                                                + "HistoricalArchiveSpoolReplayEngine.",
                                        canonicalInstrumentId, sourceJobId, sourceChunkId, ex);
                            } else {
                                log.error("CRITICAL: failed to publish historical archive event for canonical "
                                                + "instrument {} (job={}, chunk={}) AND the fallback disk spool also "
                                                + "failed. Data-lake archival for this candle will be permanently "
                                                + "missing; TimescaleDB remains the durable source of record.",
                                        canonicalInstrumentId, sourceJobId, sourceChunkId, ex);
                            }
                            if (trackable) {
                                publicationTracker.recordUnconfirmed(sourceJobId);
                            }
                        } else {
                            // Confirmed delivery: remove the now-redundant write-ahead spool entry so
                            // HistoricalArchiveSpoolReplayEngine does not later re-publish a duplicate.
                            if (spooledAhead) {
                                spooler.acknowledge(event.recordId());
                            }
                            if (trackable) {
                                publicationTracker.recordConfirmed(sourceJobId);
                            }
                        }
                    });
    }
}
