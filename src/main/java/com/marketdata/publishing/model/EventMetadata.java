package com.marketdata.publishing.model;

import java.time.Instant;
import java.util.UUID;

import com.marketdata.observability.tracing.NumericTraceIdAllocator;

public record EventMetadata(
        UUID eventId,
        EventType eventType,
        int schemaVersion,
        long instrumentToken,
        Instant timestamp,
        long producerEpochNanos,
        String traceId,
        String sourceInstanceId
) {
    public static EventMetadata create(
            EventType type,
            long token,
            String traceId,
            String instanceId
    ) {
        return new EventMetadata(
                UUID.randomUUID(),
                type,
                type.getCurrentSchemaVersion(),
                token,
                Instant.now(),
                System.nanoTime(),
                requireTraceId(traceId),
                instanceId
        );
    }

    private static String requireTraceId(String traceId) {
        if (!NumericTraceIdAllocator.isValid(traceId)) {
            throw new IllegalArgumentException("traceId must contain exactly 10 digits");
        }
        return traceId;
    }
}