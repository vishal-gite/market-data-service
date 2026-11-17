package com.marketdata.connectivity.model;

import java.time.Instant;

public record ConnectionHealthSnapshot(
        ConnectionIdentifier connectionId,
        ConnectionState state,
        long totalFramesReceived,
        long totalBytesReceived,
        long totalReconnections,
        Instant connectedSince,
        Instant lastHeartbeatAt,
        long silenceDurationMs,
        boolean isStalled
) {}