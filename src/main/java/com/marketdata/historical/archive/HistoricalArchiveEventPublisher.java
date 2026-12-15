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
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/**
 * Builds and durably records data-lake archive-publication intent for persisted candles --
 * historical backfill, live corrections, and normal (non-corrected) live 1-minute closes.
 *
 * <p>Batch 2 (R1.10/R1.11/R1.12) rewrite: previously this class owned a fire-and-forget
 * disk-spool + direct {@code KafkaTemplate} send ({@code HistoricalArchiveSpooler} /
 * {@code HistoricalArchiveSpoolReplayEngine}), with a fresh {@code UUID.randomUUID()}
 * identity on every call -- a retried/replayed publish became an indistinguishable new
 * logical observation, and acknowledging one record required rewriting the entire spool
 * file. Both responsibilities now belong to a proper DB-backed transactional outbox
 * ({@code historical_archive_outbox}, generalizing the already-proven
 * {@code candle_correction_outbox} pattern): this class only resolves canonical identity,
 * builds a deterministic-identity {@link HistoricalArchiveRecord}, and durably records it via
 * {@link HistoricalArchiveOutboxRepository#insertPending}; {@link HistoricalArchiveOutboxDispatcher}
 * is the only thing that ever attempts the actual Kafka send.</p>
 *
 * <p>Must not synchronously depend on the data-lake pipeline (Phase 7 mandate section 1):
 * {@link #publishCandle}/{@link #publishCorrectedCandle}/{@link #publishNormalLiveCandle}
 * never throw. The {@code *OrThrow} counterparts exist specifically for callers
 * ({@code JdbcHistoricalBackfillRepository}, {@code JdbcCandleRepository}) that insert the
 * archive-outbox row from inside the SAME database transaction as the candle's own write
 * (R1.10): there, a genuine failure to durably record archival intent must roll back the
 * whole transaction together with the candle write, not be silently swallowed.</p>
 */
@Component
public class HistoricalArchiveEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(HistoricalArchiveEventPublisher.class);

    private final CanonicalInstrumentMappingService mappingService;
    private final CanonicalInstrumentRepository canonicalInstrumentRepository;
    private final LiveMarketDataProvider liveProvider;
    private final HistoricalArchiveOutboxRepository outboxRepository;
    private final HistoricalArchiveOutboxDispatcher dispatcher;

    public HistoricalArchiveEventPublisher(
            CanonicalInstrumentMappingService mappingService,
            CanonicalInstrumentRepository canonicalInstrumentRepository,
            LiveMarketDataProvider liveProvider,
            HistoricalArchiveOutboxRepository outboxRepository,
            HistoricalArchiveOutboxDispatcher dispatcher
    ) {
        this.mappingService = mappingService;
        this.canonicalInstrumentRepository = canonicalInstrumentRepository;
        this.liveProvider = liveProvider;
        this.outboxRepository = outboxRepository;
        this.dispatcher = dispatcher;
    }

    /**
     * Publishes one persisted historical candle for data-lake archival. Safe to call
     * from the backfill hot path: never throws, never blocks on a Kafka ack.
     */
    public void publishCandle(HistoricalCandleRecord candle, UUID sourceJobId, UUID sourceChunkId) {
        try {
            publishCandleOrThrow(candle, sourceJobId, sourceChunkId);
        } catch (Exception e) {
            // Defensive catch-all: a data-lake publishing problem must never propagate into
            // the backfill chunk loop and fail an otherwise-successful historical fetch when
            // called outside an atomic same-transaction context.
            log.error("Unexpected error publishing historical archive event for token={} job={} chunk={}",
                    candle.instrumentToken(), sourceJobId, sourceChunkId, e);
        }
    }

    /**
     * Same as {@link #publishCandle} but propagates a genuine outbox-insert failure (R1.10):
     * intended to be called from inside {@code JdbcHistoricalBackfillRepository}'s own
     * {@code @Transactional} candle-persistence method, so that a failure here rolls back the
     * candle write too -- the caller's existing chunk-retry loop then safely re-attempts both
     * together (insertion is idempotent on the deterministic logical event id).
     */
    public void publishCandleOrThrow(HistoricalCandleRecord candle, UUID sourceJobId, UUID sourceChunkId) {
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

        recordAndDispatch(event);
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

            recordAndDispatch(event);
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
        try {
            publishNormalLiveCandleOrThrow(closedCandle);
        } catch (Exception e) {
            log.error("Unexpected error publishing normal-live-candle archive event for token={}",
                    closedCandle.instrumentToken(), e);
        }
    }

    /**
     * Same as {@link #publishNormalLiveCandle} but propagates a genuine outbox-insert failure
     * (R1.10): intended to be called from inside {@code JdbcCandleRepository}'s own
     * {@code @Transactional} closed-candle-persistence method, so a failure here rolls back
     * the candle write too.
     */
    public void publishNormalLiveCandleOrThrow(CandleBar closedCandle) {
        UUID sourceJobId = HistoricalArchiveRecord.LIVE_NORMAL_PSEUDO_JOB_ID;
        UUID sourceChunkId = UUID.randomUUID();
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

        recordAndDispatch(event);
    }

    /** Records an archive intent inside the reconstruction transaction for the scheduled dispatcher. */
    public void recordCommittedLiveCandleIntent(CandleBar bar, UUID canonicalId, String provider,
                                               UUID eventId, int sequence) {
        var instrument = canonicalInstrumentRepository.findById(canonicalId)
                .orElseThrow(() -> new IllegalStateException("Missing canonical instrument for candle archive"));
        boolean corrected = sequence > 0;
        outboxRepository.insertPending(new HistoricalArchiveRecord(
                HistoricalArchiveRecord.CURRENT_SCHEMA_VERSION, eventId, canonicalId.toString(), provider,
                bar.instrumentToken(), instrument.exchange(), instrument.segment(), instrument.tradingSymbol(),
                bar.timeFrame().name(), bar.bucketStartTime(), bar.bucketEndTime(), bar.open(), bar.high(),
                bar.low(), bar.close(), bar.volume(), bar.openInterest(), corrected
                        ? HistoricalArchiveRecord.LIVE_CORRECTION_PSEUDO_JOB_ID
                        : HistoricalArchiveRecord.LIVE_NORMAL_PSEUDO_JOB_ID,
                eventId, bar.generatedAt(), corrected ? HistoricalArchiveRecord.SOURCE_SYSTEM_LIVE_CORRECTION
                        : HistoricalArchiveRecord.SOURCE_SYSTEM_LIVE_NORMAL, sequence));
    }

    /** Transactional callers leave the intent for the scheduled dispatcher after commit. */
    private void recordAndDispatch(HistoricalArchiveRecord event) {
        outboxRepository.insertPending(event);
        if (org.springframework.transaction.support.TransactionSynchronizationManager.isActualTransactionActive()) {
            return;
        }
        UUID logicalEventId = HistoricalArchiveRecord.computeLogicalEventId(
                event.canonicalInstrumentId(), event.provider(), event.interval(),
                event.bucketStartTime(), event.sourceSystem(), event.archiveSequence());
        dispatcher.dispatchNow(logicalEventId);
    }
}
