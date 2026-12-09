package com.marketdata.historical.query;

import java.util.List;

/**
 * Part 5 (Prompt 5 of 5) / D1, closes KI-59: outcome of a bounded {@link
 * RollingOptionHistoricalQueryClient} invocation, mirroring {@link HistoricalCandleQueryOutcome}.
 * {@code resolvedSnapshotId} is the table's current snapshot id at scan time unless the caller
 * pinned an explicit one -- there is no revision-publication layer for rolling-option data to
 * pin against (see {@code IcebergRollingOptionHistoricalQueryReader}'s javadoc), so this is
 * reported as a transparency/traceability signal only, not a correctness guarantee of
 * cross-query consistency the way the candle revision-pinned path provides.
 */
public record RollingOptionHistoricalQueryOutcome(
        List<RollingOptionObservationRow> rows,
        boolean truncated,
        Long resolvedSnapshotId
) {
}
