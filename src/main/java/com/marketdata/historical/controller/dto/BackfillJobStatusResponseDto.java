package com.marketdata.historical.controller.dto;

import com.marketdata.historical.model.BackfillJobState;

import java.time.Instant;
import java.util.UUID;

public record BackfillJobStatusResponseDto(
        UUID jobId,
        long instrumentToken,
        String tradingSymbol,
        String timeframe,
        Instant startTime,
        Instant endTime,
        int totalChunks,
        int completedChunks,
        long totalCandlesPersisted,
        double progressPercent,
        BackfillJobState state,
        String errorMessage,
        Instant updatedAt
) {}