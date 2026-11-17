package com.marketdata.recovery.gap;

import java.time.Instant;
import java.util.UUID;

public record DataGapRecord(
        UUID gapId,
        long instrumentToken,
        String connectionId,
        Instant gapStartTime,
        Instant gapEndTime,
        int recoveredCandlesCount,
        RecoverySource recoverySource,
        GapStatus status,
        String errorMessage,
        Instant detectedAt,
        Instant resolvedAt
) {}