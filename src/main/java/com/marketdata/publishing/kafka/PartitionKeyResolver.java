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
 *
 * <p>D1 remediation: the fallback key is now qualified with the originating
 * provider ({@link #FALLBACK_PROVIDER_PREFIX}), not just the raw numeric token.
 * {@link EventMetadata} does not currently carry a provider field because, as of
 * this fix, every publisher reachable from this class ({@code
 * MarketDataNormalizationServiceImpl}, {@code HistoricalStreamReplayEngine},
 * {@code CandleCorrectionPublishingListener}) is fed exclusively by the Kite Java
 * decode path (Dhan and Angel One frames are forwarded to, decoded, canonicalized
 * and published entirely by the Rust sidecar -- see {@code kafka_publisher.rs} --
 * and never reach this resolver). The prefix is therefore a fixed "kite" constant
 * today, not a per-call parameter: this avoids a speculative, unused provider
 * parameter threaded through every call site for a condition that cannot currently
 * occur, while still guaranteeing that two unmapped instrument tokens that happen
 * to collide numerically across providers can never land on the same fallback
 * partition key if the Java path is ever extended to another provider -- doing so
 * would require revisiting this constant, which the Javadoc here flags explicitly.
 */
public final class PartitionKeyResolver {

    private static final Logger log = LoggerFactory.getLogger(PartitionKeyResolver.class);

    /**
     * Every current caller of {@link #resolve} is fed exclusively by the Kite Java
     * decode path (see class Javadoc). Update this if a second provider is ever
     * wired into the Java publishing path so fallback keys remain provider-qualified.
     */
    private static final String FALLBACK_PROVIDER_PREFIX = "kite:";

    private PartitionKeyResolver() {
    }

    public static String resolve(EventMetadata metadata, PublishingMetricsRecorder metrics) {
        String canonicalId = metadata.canonicalInstrumentId();
        if (canonicalId != null && !canonicalId.isBlank()) {
            return canonicalId;
        }
        metrics.recordCanonicalIdFallback();
        log.warn("No canonical instrument id resolved for token {} (eventType={}) -- falling back to "
                        + "provider-qualified token-based Kafka partitioning. This is a bounded/best-effort "
                        + "fallback, not expected steady state.",
                metadata.instrumentToken(), metadata.eventType());
        return FALLBACK_PROVIDER_PREFIX + metadata.instrumentToken();
    }
}
