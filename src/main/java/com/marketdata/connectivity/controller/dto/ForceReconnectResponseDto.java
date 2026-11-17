package com.marketdata.connectivity.controller.dto;

import java.time.Instant;

public record ForceReconnectResponseDto(
        String connectionId,
        String status,
        String message,
        Instant timestamp
) {}