package com.marketdata.historical.export;

/** Lifecycle status for a persisted {@link ExportJob} (mirrors {@code ProcessingJobStatus}'s
 * PENDING/RUNNING/COMPLETED/FAILED shape, plus an explicit PENDING state since export jobs are
 * submitted via {@code @Async} and may sit briefly before the executor picks them up). */
public enum ExportJobStatus {
    PENDING,
    RUNNING,
    COMPLETED,
    FAILED
}
