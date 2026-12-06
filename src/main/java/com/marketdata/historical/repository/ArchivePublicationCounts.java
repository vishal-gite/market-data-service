package com.marketdata.historical.repository;

/**
 * A {@code historical_backfill_jobs} row's archive-topic publication counters, as of the
 * moment this was read (Task 1.6). {@code attempted} is the number of persisted candles for
 * which a Kafka send to the archive topic was actually attempted; {@code confirmed} is the
 * subset the broker has acknowledged; {@code unconfirmed} is the subset whose send failed
 * (spooled to disk for retry, or lost if the spool itself also failed) and is therefore not
 * yet known to have reached the archive topic.
 *
 * <p>This reflects Kafka-publish confirmation only -- it does <b>not</b> confirm the
 * corresponding Iceberg table commit (see {@code KNOWN_ISSUES.md} KI-41 for that explicitly
 * scoped-out capability).</p>
 */
public record ArchivePublicationCounts(long attempted, long confirmed, long unconfirmed) {

    /**
     * @return {@code true} only if every attempted send for this job is known to have been
     *          confirmed by the broker (no unconfirmed sends and at least one attempt observed;
     *          a job with zero attempts reports {@code false} since nothing has been verified).
     */
    public boolean allConfirmed() {
        return attempted > 0 && unconfirmed == 0 && confirmed >= attempted;
    }
}
