package com.marketdata.quality.model;

import com.marketdata.common.models.NormalizedTick;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Phase 3 (Kafka DLQ) additions: {@code provider}, {@code canonicalInstrumentId},
 * {@code retryCount}, {@code firstFailureAt} and {@code lastFailureAt} preserve the
 * mandated DLQ metadata beyond the original quarantine identity/violations.
 * <p>
 * {@code canonicalInstrumentId} is nullable (best-effort resolution, see
 * {@code CanonicalInstrumentIdResolver}). {@code retryCount}/{@code firstFailureAt}/
 * {@code lastFailureAt} track publish-to-DLQ-topic failures specifically (i.e. how many
 * times emitting THIS quarantine record to the {@code qualityDlq} Kafka topic itself
 * failed) — they are 0/null on first creation and are only populated when the handler
 * falls back to disk spooling. Known limitation: {@link com.marketdata.recovery.replay.SpoolReplayEngine}
 * does not currently increment {@code retryCount}/{@code lastFailureAt} on each failed
 * replay attempt of an already-spooled quarantine record; it is tracked as explicit
 * follow-up work, not silently claimed as implemented.
 */
public record QuarantineEnvelope(
        UUID quarantineId,
        long instrumentToken,
        Instant quarantinedAt,
        NormalizedTick rejectedTick,
        List<QualityViolationRecord> violations,
        String pipelineSource,
        String provider,
        String canonicalInstrumentId,
        int retryCount,
        Instant firstFailureAt,
        Instant lastFailureAt
) {

    /** Back-compat factory for the original 6-field shape, with no DLQ-publish-failure
     * metadata recorded yet (retryCount=0, no failure timestamps). */
    public static QuarantineEnvelope create(
            UUID quarantineId,
            long instrumentToken,
            Instant quarantinedAt,
            NormalizedTick rejectedTick,
            List<QualityViolationRecord> violations,
            String pipelineSource,
            String provider,
            String canonicalInstrumentId
    ) {
        return new QuarantineEnvelope(quarantineId, instrumentToken, quarantinedAt, rejectedTick, violations,
                pipelineSource, provider, canonicalInstrumentId, 0, null, null);
    }

    /** Returns a copy with DLQ-publish-failure metadata recorded/updated for one more
     * failed attempt to emit this record to the DLQ Kafka topic. */
    public QuarantineEnvelope withRecordedFailure(Instant failureAt) {
        Instant first = this.firstFailureAt == null ? failureAt : this.firstFailureAt;
        return new QuarantineEnvelope(quarantineId, instrumentToken, quarantinedAt, rejectedTick, violations,
                pipelineSource, provider, canonicalInstrumentId, retryCount + 1, first, failureAt);
    }
}