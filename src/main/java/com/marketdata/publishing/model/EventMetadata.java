package com.marketdata.publishing.model;

import java.time.Instant;
import java.util.UUID;

import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.observability.tracing.NumericTraceIdAllocator;

public record EventMetadata(
        UUID eventId,
        EventType eventType,
        int schemaVersion,
        long instrumentToken,
        Instant timestamp,
        long producerEpochNanos,
        String traceId,
        String sourceInstanceId,
        String canonicalInstrumentId
) {
    /**
     * Back-compat overload (no resolved canonical instrument id). Prefer the
     * 5-arg overload below wherever a {@link com.marketdata.instrument.canonical.CanonicalInstrumentMappingService}
     * (or cached resolver) is available, so Kafka publishers can partition by
     * canonical identity instead of a provider-specific token (Phase 3 mandate).
     */
    public static EventMetadata create(
            EventType type,
            long token,
            String traceId,
            String instanceId
    ) {
        return create(type, token, traceId, instanceId, null);
    }

    /**
     * @param canonicalInstrumentId the resolved canonical instrument id for {@code token}, or
     *                              {@code null} if no mapping was resolvable at publish time (in
     *                              which case publishers fall back to token-based partitioning and
     *                              record a metric -- see {@code PartitionKeyResolver}).
     */
    public static EventMetadata create(
            EventType type,
            long token,
            String traceId,
            String instanceId,
            String canonicalInstrumentId
    ) {
        return new EventMetadata(
                UUID.randomUUID(),
                type,
                type.getCurrentSchemaVersion(),
                token,
                Instant.now(),
                System.nanoTime(),
                requireTraceId(traceId),
                instanceId,
                canonicalInstrumentId
        );
    }

    public static String livePersistenceSuffix(ProviderName provider) {
        return "/" + provider.name().toLowerCase(java.util.Locale.ROOT) + "/accepted-live-v1";
    }

    private static String requireTraceId(String traceId) {
        if (!NumericTraceIdAllocator.isValid(traceId)) {
            throw new IllegalArgumentException("traceId must contain exactly 10 digits");
        }
        return traceId;
    }
}