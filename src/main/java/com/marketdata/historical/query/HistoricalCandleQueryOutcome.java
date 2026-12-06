package com.marketdata.historical.query;

import java.util.List;

/**
 * Outcome of a bounded {@link IcebergHistoricalQueryClient} invocation: the matched rows
 * (already row-capped and ascending-ordered by the subprocess reader), whether the cap
 * truncated a larger result set, and the exact Iceberg snapshot id the data was read as of
 * (never {@code null} on success — a query against a never-written table returns an empty
 * row list with a {@code null} snapshot id, which the caller must treat distinctly from "the
 * subprocess failed").
 */
public record HistoricalCandleQueryOutcome(
        List<HistoricalCandleRow> rows,
        boolean truncated,
        Long resolvedSnapshotId
) {
}
