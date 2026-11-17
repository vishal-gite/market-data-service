package com.marketdata.recovery.replay;

import java.time.Instant;
import java.util.UUID;

public record ReplayResult(
        UUID replayId,
        long instrumentToken,
        int ticksReplayed,
        int candlesReplayed,
        long durationMs,
        Instant completedAt
) {}