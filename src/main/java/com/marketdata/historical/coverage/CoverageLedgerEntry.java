package com.marketdata.historical.coverage;

import com.marketdata.candle.model.TimeFrame;

import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

/**
 * A single reconciled row of the historical coverage ledger: how much data actually exists for
 * one instrument/timeframe/trading-day cell, versus how much was expected.
 *
 * <p>Batch 4.2 adds {@code source}/{@code sourceJobId} lineage so a row written synchronously on
 * backfill-job completion ({@link CoverageSource#JOB_COMPLETION}) can be distinguished from one
 * written by the pre-existing scheduled sweep ({@link CoverageSource#SCHEDULED}). Both writers
 * share the same upsert key (instrument, timeframe, trading date), so whichever runs last simply
 * overwrites the lineage of the other — this is intentional: the ledger always reflects the most
 * recently reconciled truth, not "who reconciled first".
 */
public record CoverageLedgerEntry(
        long instrumentToken,
        String tradingSymbol,
        TimeFrame timeframe,
        LocalDate tradingDate,
        boolean isDerivative,
        int candleCount,
        int expectedCandleCount,
        CoverageStatus status,
        Instant firstCandle,
        Instant lastCandle,
        Instant checkedAt,
        CoverageSource source,
        UUID sourceJobId
) {
    /** Convenience constructor for the pre-4.2 scheduled-only call sites: defaults to {@code SCHEDULED}/no job id. */
    public CoverageLedgerEntry(
            long instrumentToken, String tradingSymbol, TimeFrame timeframe, LocalDate tradingDate,
            boolean isDerivative, int candleCount, int expectedCandleCount, CoverageStatus status,
            Instant firstCandle, Instant lastCandle, Instant checkedAt
    ) {
        this(instrumentToken, tradingSymbol, timeframe, tradingDate, isDerivative, candleCount, expectedCandleCount,
                status, firstCandle, lastCandle, checkedAt, CoverageSource.SCHEDULED, null);
    }
}
