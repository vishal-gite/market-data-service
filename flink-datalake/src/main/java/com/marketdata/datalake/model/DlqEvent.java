package com.marketdata.datalake.model;

import java.io.Serializable;
import java.time.Instant;

/**
 * Dead-letter envelope for a raw Kafka record that could not be parsed or failed
 * {@link ArchiveRecordValidator} validation. The original raw JSON payload is
 * preserved verbatim so nothing is silently discarded and the record can be
 * inspected/replayed manually after a fix, mirroring the Phase 3 DLQ design
 * (original event + failure reason + timestamp preserved).
 */
public class DlqEvent implements Serializable {

    private static final long serialVersionUID = 1L;

    private String rawPayload;
    private String failureReason;
    private Instant failedAt;
    private String sourceTopic;
    private int sourcePartition;
    private long sourceOffset;

    public DlqEvent() {
        // Required no-arg constructor for Flink's POJO serializer and Jackson.
    }

    public DlqEvent(String rawPayload, String failureReason, Instant failedAt,
                     String sourceTopic, int sourcePartition, long sourceOffset) {
        this.rawPayload = rawPayload;
        this.failureReason = failureReason;
        this.failedAt = failedAt;
        this.sourceTopic = sourceTopic;
        this.sourcePartition = sourcePartition;
        this.sourceOffset = sourceOffset;
    }

    public String getRawPayload() {
        return rawPayload;
    }

    public void setRawPayload(String rawPayload) {
        this.rawPayload = rawPayload;
    }

    public String getFailureReason() {
        return failureReason;
    }

    public void setFailureReason(String failureReason) {
        this.failureReason = failureReason;
    }

    public Instant getFailedAt() {
        return failedAt;
    }

    public void setFailedAt(Instant failedAt) {
        this.failedAt = failedAt;
    }

    public String getSourceTopic() {
        return sourceTopic;
    }

    public void setSourceTopic(String sourceTopic) {
        this.sourceTopic = sourceTopic;
    }

    public int getSourcePartition() {
        return sourcePartition;
    }

    public void setSourcePartition(int sourcePartition) {
        this.sourcePartition = sourcePartition;
    }

    public long getSourceOffset() {
        return sourceOffset;
    }

    public void setSourceOffset(long sourceOffset) {
        this.sourceOffset = sourceOffset;
    }

    @Override
    public String toString() {
        return "DlqEvent{failureReason=" + failureReason
                + ", sourceTopic=" + sourceTopic
                + ", sourcePartition=" + sourcePartition
                + ", sourceOffset=" + sourceOffset
                + ", failedAt=" + failedAt
                + '}';
    }
}
