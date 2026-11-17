package com.marketdata.recovery.reconciliation;

import java.math.BigDecimal;
import java.time.Instant;

public record CandleVarianceRecord(
        long instrumentToken,
        Instant bucketStartTime,
        DiscrepancyType discrepancyType,
        BigDecimal localClose,
        BigDecimal officialClose,
        long localVolume,
        long officialVolume,
        boolean autoHealed
) {}