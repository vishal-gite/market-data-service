package com.marketdata.historical.derivation;

/** Mirrors the subset of Flink's job states ({@code org.apache.flink.api.common.JobStatus})
 * relevant to orchestration decisions, without requiring a Flink dependency on the classpath. */
public enum FlinkJobState {
    RUNNING,
    FINISHED,
    FAILED,
    CANCELED,
    /** The Flink REST API returned HTTP 404 for the job id -- either never existed (shouldn't
     * happen for a job id we ourselves recorded) or the JobManager has forgotten it (e.g. after
     * a cluster restart that cleared in-memory archived-job history); callers must treat this
     * as "unknown outcome, needs manual/snapshot-based reconciliation", not as FAILED. */
    NOT_FOUND,
    UNKNOWN;

    static FlinkJobState fromFlinkState(String rawState) {
        return switch (rawState) {
            case "CREATED", "RUNNING", "RESTARTING", "RECONCILING", "SUSPENDED" -> RUNNING;
            case "FINISHED" -> FINISHED;
            case "FAILED", "FAILING" -> FAILED;
            case "CANCELED", "CANCELLING" -> CANCELED;
            default -> UNKNOWN;
        };
    }

    public boolean isTerminal() {
        return this == FINISHED || this == FAILED || this == CANCELED;
    }
}
