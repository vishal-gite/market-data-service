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
 * itself) when either:
 * <ul>
 *   <li>{@code missingDataEvaluationStatus != EVALUATED} — the coverage-gap evaluation never
 *       actually ran, so "no missing data" cannot be asserted; or</li>
 *   <li>{@code archivePublicationCounts} is known and reports at least one unconfirmed
 *       archive-topic publish — a send that is known to have failed and is not yet known to
 *       have reached the archive topic (whether or not the disk-spool retry path later
 *       succeeds).</li>
 * </ul>
 * A {@code null} {@code archivePublicationCounts} (tracking not wired in this deployment) does
 * not by itself withhold {@code DATASET_READY} — there is no evidence of a problem, only an
 * absence of visibility, consistent with this system's existing fire-and-forget archive
 * publication design (see {@code HistoricalArchiveEventPublisher}). This is a best-effort,
 * point-in-time check, not a hard guarantee; it does not confirm the corresponding Iceberg
 * table commit (see {@code KNOWN_ISSUES.md} KI-41).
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
        ArchivePublicationCounts counts = manifest.archivePublicationCounts();
        return counts == null || counts.unconfirmed() == 0;
    }

    private static String notReadyReason(DatasetManifest manifest) {
        if (manifest.missingDataEvaluationStatus() != MissingDataEvaluationStatus.EVALUATED) {
            return "missing-data/quality evaluation status is " + manifest.missingDataEvaluationStatus()
                    + " (coverage gaps were never actually evaluated)";
        }
        ArchivePublicationCounts counts = manifest.archivePublicationCounts();
        return "archive-topic publication has " + counts.unconfirmed() + " unconfirmed send(s) out of "
                + counts.attempted() + " attempted";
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
