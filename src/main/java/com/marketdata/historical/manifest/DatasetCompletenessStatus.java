package com.marketdata.historical.manifest;

/**
 * Derived from {@code BackfillAuditRecord}'s chunk counters, per the rule defined in
 * {@code docs/HISTORICAL_S2_S3_DATASET_CONTRACT.md} §1:
 * <ul>
 *   <li>{@link #COMPLETE} iff {@code chunksFailed == 0 && chunksPending == 0}.</li>
 *   <li>{@link #PARTIAL} iff {@code chunksSucceeded > 0} and
 *       ({@code chunksFailed > 0} or {@code chunksPending > 0}).</li>
 *   <li>{@link #FAILED} iff {@code chunksSucceeded == 0}.</li>
 * </ul>
 */
public enum DatasetCompletenessStatus {
    COMPLETE,
    PARTIAL,
    FAILED;

    public static DatasetCompletenessStatus fromChunkCounts(int chunksSucceeded, int chunksFailed, int chunksPending) {
        if (chunksSucceeded == 0) {
            return FAILED;
        }
        if (chunksFailed == 0 && chunksPending == 0) {
            return COMPLETE;
        }
        return PARTIAL;
    }
}
