package com.marketdata.datalake.derive;

import java.io.Serializable;
import java.util.Objects;

/** Outcome of processing one {@link DerivationTaskSpec}, for job-level reporting/lineage. */
public final class DerivationTaskResult implements Serializable {

    private static final long serialVersionUID = 1L;

    private String canonicalInstrumentId;
    private String tradingDate;
    private String operationId;
    private int producedCandleCount;
    private int partialCandleCount;
    private int missingBucketCount;
    private boolean skippedAlreadyCommitted;
    private String errorMessage;

    public DerivationTaskResult() {
        // Required no-arg constructor for Flink's POJO serializer.
    }

    public static DerivationTaskResult success(
            String canonicalInstrumentId, String tradingDate, String operationId, int producedCandleCount,
            int partialCandleCount, int missingBucketCount, boolean skippedAlreadyCommitted) {
        DerivationTaskResult r = new DerivationTaskResult();
        r.canonicalInstrumentId = canonicalInstrumentId;
        r.tradingDate = tradingDate;
        r.operationId = operationId;
        r.producedCandleCount = producedCandleCount;
        r.partialCandleCount = partialCandleCount;
        r.missingBucketCount = missingBucketCount;
        r.skippedAlreadyCommitted = skippedAlreadyCommitted;
        return r;
    }

    public static DerivationTaskResult failure(
            String canonicalInstrumentId, String tradingDate, String operationId, String errorMessage) {
        DerivationTaskResult r = new DerivationTaskResult();
        r.canonicalInstrumentId = canonicalInstrumentId;
        r.tradingDate = tradingDate;
        r.operationId = operationId;
        r.errorMessage = Objects.requireNonNull(errorMessage);
        return r;
    }

    public boolean isFailure() {
        return errorMessage != null;
    }

    public String getCanonicalInstrumentId() {
        return canonicalInstrumentId;
    }

    public void setCanonicalInstrumentId(String canonicalInstrumentId) {
        this.canonicalInstrumentId = canonicalInstrumentId;
    }

    public String getTradingDate() {
        return tradingDate;
    }

    public void setTradingDate(String tradingDate) {
        this.tradingDate = tradingDate;
    }

    /**
     * Batch 3 / R1.06+R1.09: the task's deterministic {@link DerivationTaskSpec#operationId()},
     * carried through to the results file so the Spring-side poller can reconcile actual output
     * (this field) against expected task identities, and so job-specific Iceberg snapshot
     * resolution ({@code SnapshotInspector#resolveJobSnapshot}) can filter on the exact {@code
     * source_job_id} values this job actually wrote, rather than reconstructing them from parts.
     */
    public String getOperationId() {
        return operationId;
    }

    public void setOperationId(String operationId) {
        this.operationId = operationId;
    }

    public int getProducedCandleCount() {
        return producedCandleCount;
    }

    public void setProducedCandleCount(int producedCandleCount) {
        this.producedCandleCount = producedCandleCount;
    }

    public int getPartialCandleCount() {
        return partialCandleCount;
    }

    public void setPartialCandleCount(int partialCandleCount) {
        this.partialCandleCount = partialCandleCount;
    }

    public int getMissingBucketCount() {
        return missingBucketCount;
    }

    public void setMissingBucketCount(int missingBucketCount) {
        this.missingBucketCount = missingBucketCount;
    }

    public boolean isSkippedAlreadyCommitted() {
        return skippedAlreadyCommitted;
    }

    public void setSkippedAlreadyCommitted(boolean skippedAlreadyCommitted) {
        this.skippedAlreadyCommitted = skippedAlreadyCommitted;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public void setErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
    }
}
