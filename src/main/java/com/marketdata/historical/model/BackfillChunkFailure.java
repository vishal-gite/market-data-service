package com.marketdata.historical.model;

import java.time.Instant;
import java.util.UUID;

public record BackfillChunkFailure(
        UUID jobId,
        long instrumentToken,
        Instant from,
        Instant to,
        String reason,
        Instant lastAttemptAt
) {}
