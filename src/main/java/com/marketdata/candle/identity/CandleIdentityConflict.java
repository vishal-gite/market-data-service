package com.marketdata.candle.identity;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * A durably-recorded candle identity conflict (Part 1 remediation follow-up to Task 1.1/1.2):
 * a write that was rejected by the cross-provider/cross-instrument-identity upsert guard in
 * {@code JdbcCandleRepository}/{@code JdbcHistoricalBackfillRepository}, preserved here for
 * operator review and possible manual reconciliation since the guard itself only drops the
 * write rather than merging or fabricating a resolution -- a WARN log line and a metric alone
 * discard the candidate's actual values the moment the write is skipped.
 */
public record CandleIdentityConflict(
        UUID id,
        String conflictPath,
        long instrumentToken,
        Instant bucket,
        String timeframe,
        String existingDataSource,
        String existingSourceProvider,
        UUID existingCanonicalInstrumentId,
        String candidateSourceProvider,
        UUID candidateCanonicalInstrumentId,
        BigDecimal candidateOpen,
        BigDecimal candidateHigh,
        BigDecimal candidateLow,
        BigDecimal candidateClose,
        Long candidateVolume,
        Long candidateOpenInterest
) {
    public static CandleIdentityConflict of(
            String conflictPath,
            long instrumentToken,
            Instant bucket,
            String timeframe,
            String existingDataSource,
            String existingSourceProvider,
            UUID existingCanonicalInstrumentId,
            String candidateSourceProvider,
            UUID candidateCanonicalInstrumentId,
            BigDecimal candidateOpen,
            BigDecimal candidateHigh,
            BigDecimal candidateLow,
            BigDecimal candidateClose,
            Long candidateVolume,
            Long candidateOpenInterest
    ) {
        return new CandleIdentityConflict(
                UUID.randomUUID(), conflictPath, instrumentToken, bucket, timeframe,
                existingDataSource, existingSourceProvider, existingCanonicalInstrumentId,
                candidateSourceProvider, candidateCanonicalInstrumentId,
                candidateOpen, candidateHigh, candidateLow, candidateClose,
                candidateVolume, candidateOpenInterest
        );
    }
}
