package com.marketdata.historical.manifest;

/**
 * Part 1 residual remediation (item 3 / KI-41): whether this job's persisted candles have been
 * verified to actually exist in a <em>committed</em> Iceberg snapshot of {@code
 * historical.candles} (identified by {@code source_job_id}), as opposed to merely having been
 * sent to the Kafka archive topic that feeds the data-lake pipeline. A successful Kafka send
 * confirms delivery to the broker, not that the Flink streaming-archive consumer ever read,
 * converted and committed those records into Iceberg -- those are two independently-failing
 * steps.
 */
public enum IcebergArchiveCommitStatus {
    /** At least one row with this job's {@code source_job_id} was found in the current Iceberg snapshot. */
    COMMITTED,

    /** The Iceberg table was reachable and inspected, but no row with this job's {@code
     * source_job_id} was found in the current snapshot -- the archive commit has not (yet)
     * happened. */
    NOT_COMMITTED,

    /** The verification itself could not be performed (inspector jar missing, subprocess
     * failure/timeout, or Iceberg catalog unreachable) -- this is explicitly NOT evidence that
     * the commit happened, and must not be treated as equivalent to {@link #COMMITTED}. */
    UNKNOWN
}
