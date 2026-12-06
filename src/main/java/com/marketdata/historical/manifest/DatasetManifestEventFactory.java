package com.marketdata.historical.manifest;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Derives which events to emit for a given manifest, per the partial-completion rules in
 * {@code docs/HISTORICAL_S2_S3_DATASET_CONTRACT.md} §2.4:
 * <ul>
 *   <li>{@code COMPLETE}: emits both {@code JOB_COMPLETED} and {@code DATASET_READY}.</li>
 *   <li>{@code PARTIAL}: emits only {@code JOB_COMPLETED} — {@code DATASET_READY} is
 *       reserved for {@code COMPLETE} so consumers never need to special-case partial data
 *       arriving as "ready".</li>
 *   <li>{@code FAILED}: emits only {@code JOB_FAILED}.</li>
 * </ul>
 */
public final class DatasetManifestEventFactory {

    private DatasetManifestEventFactory() {
    }

    public static List<DatasetManifestEvent> eventsFor(DatasetManifest manifest) {
        List<DatasetManifestEvent> events = new ArrayList<>();
        switch (manifest.completenessStatus()) {
            case COMPLETE -> {
                events.add(envelope(DatasetManifestEventType.JOB_COMPLETED, manifest));
                events.add(envelope(DatasetManifestEventType.DATASET_READY, manifest));
            }
            case PARTIAL -> events.add(envelope(DatasetManifestEventType.JOB_COMPLETED, manifest));
            case FAILED -> events.add(envelope(DatasetManifestEventType.JOB_FAILED, manifest));
        }
        return events;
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
