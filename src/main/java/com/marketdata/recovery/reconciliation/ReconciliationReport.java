package com.marketdata.recovery.reconciliation;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

public record ReconciliationReport(
        UUID reportId,
        long instrumentToken,
        LocalDate tradingDate,
        int totalBarsEvaluated,
        int matchedBars,
        int discrepanciesFound,
        int healedBars,
        int missingBarsBackfilled,
        String status,
        List<CandleVarianceRecord> variances,
        Instant executedAt
) {}