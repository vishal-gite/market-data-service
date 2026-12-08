package com.marketdata.historical.rollingoption;

import com.marketdata.historical.dhan.rollingoption.RollingOptionDataField;
import com.marketdata.historical.dhan.rollingoption.RollingOptionExpiryFlag;
import com.marketdata.historical.model.BackfillJobState;
import com.marketdata.instrument.model.OptionType;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

/**
 * Durable progress record for a rolling-option ingestion job (Batch 4 / Task 2.2). Reuses
 * {@link BackfillJobState} rather than inventing a parallel state enum: the lifecycle
 * (submitted -> in progress -> completed/partially-failed/failed/cancelled, resumable at any
 * non-terminal state) is identical in shape to exact-contract historical backfill, only the
 * identity model and persisted observation shape differ.
 */
public record RollingOptionIngestionJob(
        UUID jobId,
        String provider,
        String underlyingSecurityId,
        String exchangeSegment,
        String instrumentType,
        RollingOptionExpiryFlag expiryFlag,
        int expiryCode,
        List<String> strikeSelections,
        OptionType optionType,
        int intervalMinutes,
        List<RollingOptionDataField> requiredFields,
        LocalDate startDate,
        LocalDate endDate,
        int totalChunks,
        int completedChunks,
        long totalObservationsPersisted,
        BackfillJobState state,
        String errorMessage,
        Instant createdAt,
        Instant updatedAt
) {
    public double getPercentageComplete() {
        if (totalChunks <= 0) {
            return 0.0;
        }
        return ((double) completedChunks / totalChunks) * 100.0;
    }
}
