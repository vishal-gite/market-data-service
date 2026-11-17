package com.marketdata.connectivity.controller.dto;

import com.marketdata.connectivity.model.ConnectionState;

import java.time.Instant;

public record ConnectionStatusResponseDto(
        String connectionId,
        ConnectionState state,
        long totalFramesReceived,
        long totalBytesReceived,
        long totalReconnections,
        Instant connectedSince,
        Instant lastHeartbeatAt,
        long silenceDurationMs,
        boolean isStalled
) {}