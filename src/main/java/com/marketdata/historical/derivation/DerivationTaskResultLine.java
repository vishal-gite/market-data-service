package com.marketdata.historical.derivation;

/**
 * Deserialization target for one JSON line written by the flink-datalake module's {@code
 * DerivationResultFileSink} (one line per {@code DerivationTaskResult}). Deliberately a
 * hand-mirrored plain POJO rather than a shared type: this Spring module and {@code
 * flink-datalake} never share a classpath (see {@code IcebergSnapshotInspectorClient} class
 * javadoc for the established cross-module boundary convention), so the field/property names
 * here must simply match the flink-side class's Jackson-visible getters, not its actual type.
 *
 * <p>Used by {@link DerivationJobStatusPoller} (Part 1 residual remediation item 4) to confirm
 * a {@code FINISHED} Flink report reflects this job's own complete, committed output: every
 * submitted task must have produced exactly one line, and none may report {@code errorMessage}.
 * A {@code producedCandleCount} of zero with a {@code null errorMessage} is a legitimate empty
 * result (no authoritative 1-minute input existed for that instrument/date), not a failure.</p>
 */
public final class DerivationTaskResultLine {

    private String canonicalInstrumentId;
    private String tradingDate;
    private int producedCandleCount;
    private int partialCandleCount;
    private int missingBucketCount;
    private boolean skippedAlreadyCommitted;
    private String errorMessage;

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

    public boolean isFailure() {
        return errorMessage != null;
    }
}
