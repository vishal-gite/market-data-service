package com.marketdata.datalake.iceberg;

/**
 * Thrown by {@link IcebergRowDeltaWriter#replace} (rem-4.4) when a concurrent writer keeps
 * invalidating this operation's commit after every retry attempt has been exhausted.
 *
 * <p>This is a genuine, durable conflict the caller must handle explicitly (e.g. re-queue the
 * correction for a later attempt, or alert on a persistently contended partition) rather than an
 * exception the writer itself should swallow or infinitely retry -- unbounded retries under
 * sustained contention would simply convert a correctness problem into a liveness problem.</p>
 */
public final class IcebergConcurrentWriteConflictException extends RuntimeException {

    private final String operationId;
    private final int attempts;

    public IcebergConcurrentWriteConflictException(String operationId, int attempts, Throwable cause) {
        super("IcebergRowDeltaWriter.replace() operationId=" + operationId + " failed after " + attempts
                + " commit attempt(s) due to repeated concurrent-writer conflicts", cause);
        this.operationId = operationId;
        this.attempts = attempts;
    }

    public String operationId() {
        return operationId;
    }

    public int attempts() {
        return attempts;
    }
}
