package com.marketdata.ingestion.model;

import java.time.Instant;
import java.util.Objects;

public record RawPacketEnvelope(
        byte[] payload,
        int offset,
        int length,
        long ingressNanos,
        Instant ingressTimestamp,
        String connectionId
) {
    public RawPacketEnvelope {
        Objects.requireNonNull(payload, "Payload byte array cannot be null");
        if (length <= 0 || offset < 0 || (offset + length) > payload.length) {
            throw new IllegalArgumentException("Invalid byte slice bounds: offset=" + offset + ", length=" + length);
        }
    }

    public static RawPacketEnvelope wrap(byte[] data, String connectionId) {
        return new RawPacketEnvelope(
                data,
                0,
                data.length,
                System.nanoTime(),
                Instant.now(),
                connectionId
        );
    }
}