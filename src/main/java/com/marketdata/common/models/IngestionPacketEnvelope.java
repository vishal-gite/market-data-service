package com.marketdata.common.models;

import java.time.Instant;

public record IngestionPacketEnvelope(
        byte[] byteBuffer,
        int offset,
        int length,
        long ingressNanos,
        Instant receivedTimestamp,
        String connectionIdentifier
) {}