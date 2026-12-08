package com.marketdata.historical.rollingoption;

import java.time.LocalDate;
import java.util.UUID;

/**
 * One unit of durable, independently resumable work within a rolling-option ingestion job
 * (Batch 4 / Task 2.3): a single ATM-relative strike selection sliced into a single bounded
 * date-range chunk. A job requesting N strike selections over M date chunks expands into
 * N x M independent {@code RollingOptionChunkTask}s, each separately tracked in
 * {@code rolling_option_chunk_executions} and safely retried/resumed without affecting the
 * others.
 */
public record RollingOptionChunkTask(
        UUID chunkId,
        String strike,
        int sequenceIndex,
        LocalDate fromDate,
        LocalDate toDate
) {
    public RollingOptionChunkTask {
        if (chunkId == null) {
            throw new IllegalArgumentException("chunkId is required");
        }
        if (strike == null || strike.isBlank()) {
            throw new IllegalArgumentException("strike is required");
        }
        if (fromDate == null || toDate == null || toDate.isBefore(fromDate)) {
            throw new IllegalArgumentException("a valid [fromDate, toDate] range is required");
        }
    }
}
