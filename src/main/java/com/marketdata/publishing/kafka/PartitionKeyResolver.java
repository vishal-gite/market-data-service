package com.marketdata.publishing.kafka;

import com.marketdata.publishing.metrics.PublishingMetricsRecorder;
import com.marketdata.publishing.model.EventMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Single source of truth for Kafka partition-key selection across all Service 1
 * publishers (Phase 3 mandate: "use canonical instrument ID as the Kafka partition
 * key... never partition production events using temporary broker-specific
 * tokens").
 *
 * <p>Per the explicit Phase 3 decision (the Java ingestion path does not yet
 * resolve a canonical id for every tick), a missing canonical id is a best-effort
 * fallback rather than a hard rejection: the event is still published, keyed by
 * the raw provider token, and a metric + rate-limited warning are recorded so the
 * gap is visible and alertable rather than silent. Once canonical mapping coverage
 * reaches 100% of live instruments this fallback path should see zero traffic.
 */
final class PartitionKeyResolver {

    private static final Logger log = LoggerFactory.getLogger(PartitionKeyResolver.class);

    private PartitionKeyResolver() {
    }

    static String resolve(EventMetadata metadata, PublishingMetricsRecorder metrics) {
        String canonicalId = metadata.canonicalInstrumentId();
        if (canonicalId != null && !canonicalId.isBlank()) {
            return canonicalId;
        }
        metrics.recordCanonicalIdFallback();
        log.warn("No canonical instrument id resolved for token {} (eventType={}) -- falling back to "
                        + "token-based Kafka partitioning. This is a bounded/best-effort fallback, not expected steady state.",
                metadata.instrumentToken(), metadata.eventType());
        return String.valueOf(metadata.instrumentToken());
    }
}
