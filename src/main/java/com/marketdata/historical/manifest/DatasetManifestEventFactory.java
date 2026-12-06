package com.marketdata.historical.manifest;

import com.marketdata.historical.repository.ArchivePublicationCounts;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Derives which events to emit for a given manifest, per the partial-completion rules in
 * {@code docs/HISTORICAL_S2_S3_DATASET_CONTRACT.md} §2.4:
 * <ul>
 *   <li>{@code COMPLETE}: emits {@code JOB_COMPLETED} and, when the manifest additionally
 *       satisfies the Task 1.6 dataset-readiness checks below, {@code DATASET_READY}.</li>
 *   <li>{@code PARTIAL}: emits only {@code JOB_COMPLETED} — {@code DATASET_READY} is
 *       reserved for {@code COMPLETE} so consumers never need to special-case partial data
 *       arriving as "ready".</li>
 *   <li>{@code FAILED}: emits only {@code JOB_FAILED}.</li>
 * </ul>
 *
 * <p><b>Task 1.6 (dataset readiness vs. ingestion completion):</b> {@code completenessStatus ==
 * COMPLETE} alone only proves TimescaleDB chunk persistence succeeded; it says nothing about
 * whether the data was ever evaluated for quality gaps, or whether it reached the Kafka archive
 * topic that feeds the downstream data-lake pipeline. {@code DATASET_READY} is now additionally
 * withheld (falling back to {@code JOB_COMPLETED} only, never blocking or failing the job
 * itself) when any of the following holds:
 * <ul>
 *   <li>{@code missingDataEvaluationStatus != EVALUATED} — the coverage-gap evaluation never
 *       actually ran, so "no missing data" cannot be asserted; or</li>
 *   <li>{@code missingDataSummary} is non-empty — coverage is known to be incomplete; or</li>
 *   <li>{@code archivePublicationCounts} is {@code null} (tracking unavailable in this
 *       deployment) or reports at least one unconfirmed archive-topic publish — missing or
 *       incomplete archive tracking is no longer treated as "no evidence of a problem" (Part 1
 *       residual remediation item 2: a dataset must not be marked READY purely because nobody
 *       was watching); or</li>
 *   <li>{@code canonicalInstrumentId} is unresolved (ambiguous mapping history, or no mapping at
 *       all) — an unresolved identity must not qualify a dataset as consumption-ready; or</li>
 *   <li>{@code icebergArchiveCommitStatus != COMMITTED} — Kafka archive-topic delivery is not
 *       proof the data-lake Iceberg table actually committed the rows (KI-41); {@code
 *       UNKNOWN} (verification unavailable) is treated the same as {@code NOT_COMMITTED}, never
 *       as a pass.</li>
 * </ul>
 * This is a best-effort, point-in-time check performed at manifest-build time, not a hard
 * guarantee the first evaluation will ever observe every condition satisfied simultaneously (an
 * unconfirmed archive send may confirm moments later, or the Iceberg streaming-archive consumer
 * may commit after a short lag). See {@link DatasetManifestPublicationRecoveryScheduler
 * #reconcileDatasetReadiness()} for the durable reconciliation sweep that re-evaluates a
 * previously-withheld {@code DATASET_READY} and publishes it once conditions are actually
 * satisfied.
 */
public final class DatasetManifestEventFactory {

    private static final Logger log = LoggerFactory.getLogger(DatasetManifestEventFactory.class);

    private DatasetManifestEventFactory() {
    }

    public static List<DatasetManifestEvent> eventsFor(DatasetManifest manifest) {
        List<DatasetManifestEvent> events = new ArrayList<>();
        switch (manifest.completenessStatus()) {
            case COMPLETE -> {
                events.add(envelope(DatasetManifestEventType.JOB_COMPLETED, manifest));
                if (isReadyForConsumption(manifest)) {
                    events.add(envelope(DatasetManifestEventType.DATASET_READY, manifest));
                } else {
                    log.warn("Withholding DATASET_READY for job {} (datasetId={}): {}. Ingestion completed "
                                    + "(JOB_COMPLETED emitted); full dataset readiness will not be signalled until "
                                    + "resolved.",
                            manifest.jobId(), manifest.datasetId(), notReadyReason(manifest));
                }
            }
            case PARTIAL -> events.add(envelope(DatasetManifestEventType.JOB_COMPLETED, manifest));
            case FAILED -> events.add(envelope(DatasetManifestEventType.JOB_FAILED, manifest));
        }
        return events;
    }

    private static boolean isReadyForConsumption(DatasetManifest manifest) {
        if (manifest.missingDataEvaluationStatus() != MissingDataEvaluationStatus.EVALUATED) {
            return false;
        }
        if (!manifest.missingDataSummary().isEmpty()) {
            return false;
        }
        ArchivePublicationCounts counts = manifest.archivePublicationCounts();
        if (counts == null || counts.unconfirmed() != 0) {
            return false;
        }
        if (manifest.canonicalInstrumentId() == null) {
            return false;
        }
        return manifest.icebergArchiveCommitStatus() == IcebergArchiveCommitStatus.COMMITTED;
    }

    private static String notReadyReason(DatasetManifest manifest) {
        if (manifest.missingDataEvaluationStatus() != MissingDataEvaluationStatus.EVALUATED) {
            return "missing-data/quality evaluation status is " + manifest.missingDataEvaluationStatus()
                    + " (coverage gaps were never actually evaluated)";
        }
        if (!manifest.missingDataSummary().isEmpty()) {
            return "coverage is incomplete (" + manifest.missingDataSummary().size() + " unresolved gap(s))";
        }
        ArchivePublicationCounts counts = manifest.archivePublicationCounts();
        if (counts == null) {
            return "archive-publication tracking is unavailable in this deployment (no evidence the data reached "
                    + "the archive topic)";
        }
        if (counts.unconfirmed() != 0) {
            return "archive-topic publication has " + counts.unconfirmed() + " unconfirmed send(s) out of "
                    + counts.attempted() + " attempted";
        }
        if (manifest.canonicalInstrumentId() == null) {
            return "manifest-level canonical_instrument_id is unresolved (ambiguous or no overlapping mapping)";
        }
        return "Iceberg archive commit status is " + manifest.icebergArchiveCommitStatus()
                + " (not confirmed COMMITTED)";
    }

    /**
     * Phase 4.3 reliability fix: deterministic (not random) {@code eventId}, derived from
     * {@code (datasetId, datasetVersion, eventType)}. A retried publication for the same
     * logical manifest outcome — whether retried automatically after a Kafka failure, swept up
     * by the recovery scheduler after a restart, or re-triggered via the manual publish endpoint
     * — now produces the *same* {@code eventId} each time, giving Kafka consumers a stable key
     * to deduplicate on. This does not by itself guarantee exactly-once delivery (delivery is
     * still at-least-once); it only makes consumer-side dedup possible where it wasn't before.
     */
    private static DatasetManifestEvent envelope(DatasetManifestEventType type, DatasetManifest manifest) {
        UUID eventId = UUID.nameUUIDFromBytes(
                (manifest.datasetId() + '|' + manifest.datasetVersion() + '|' + type)
                        .getBytes(StandardCharsets.UTF_8)
        );
        return new DatasetManifestEvent(
                eventId,
                type,
                manifest.datasetId(),
                manifest.datasetVersion(),
                manifest.jobId(),
                Instant.now(),
                manifest
        );
    }
}
