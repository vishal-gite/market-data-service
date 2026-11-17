package com.marketdata.recovery.replay;

import java.time.Instant;

public record SpoolReplayResult(
        int filesProcessed,
        long eventsReplayed,
        long failedEvents,
        Instant completedAt
) {}