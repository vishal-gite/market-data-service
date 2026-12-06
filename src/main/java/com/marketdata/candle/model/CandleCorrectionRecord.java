package com.marketdata.candle.model;

import java.time.Instant;
import java.util.UUID;

public record CandleCorrectionRecord(
        UUID correctionId,
        long instrumentToken,
        Instant bucketStartTime,
        TimeFrame timeFrame,
        CandleBar originalCandle,
        CandleBar correctedCandle,
        String reason,
        Instant appliedAt,
        int correctionSequence
) {}