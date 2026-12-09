package com.marketdata.datalake.serde;

import com.marketdata.datalake.model.ArchiveRollingOptionRecord;
import com.marketdata.datalake.model.DlqEvent;

import java.io.Serializable;

/**
 * Rolling-option counterpart of {@link ParsedEnvelope} (Batch 8, closes KI-50): carries either a
 * successfully parsed+validated {@link ArchiveRollingOptionRecord} or a {@link DlqEvent}.
 *
 * <p>A single {@code RollingOptionArchiveEvent} Kafka message carries a <em>list</em> of
 * observations per ingestion chunk, so {@link RollingOptionArchiveRecordDeserializationSchema}
 * emits zero or more of these envelopes per raw Kafka record -- one per observation -- rather
 * than the 1:1 mapping {@link ArchiveRecordDeserializationSchema} uses for candles. Reusing the
 * same "exactly one of the two fields is non-null" envelope shape, just emitted multiple times,
 * keeps {@link com.marketdata.datalake.job.RollingOptionRecordRouter} structurally identical to
 * {@link com.marketdata.datalake.job.RecordRouter}.
 */
public final class RollingOptionParsedEnvelope implements Serializable {

    private static final long serialVersionUID = 1L;

    private final ArchiveRollingOptionRecord record;
    private final DlqEvent dlqEvent;

    private RollingOptionParsedEnvelope(ArchiveRollingOptionRecord record, DlqEvent dlqEvent) {
        this.record = record;
        this.dlqEvent = dlqEvent;
    }

    public static RollingOptionParsedEnvelope ofRecord(ArchiveRollingOptionRecord record) {
        return new RollingOptionParsedEnvelope(record, null);
    }

    public static RollingOptionParsedEnvelope ofDlq(DlqEvent dlqEvent) {
        return new RollingOptionParsedEnvelope(null, dlqEvent);
    }

    public boolean isValid() {
        return record != null;
    }

    public ArchiveRollingOptionRecord record() {
        return record;
    }

    public DlqEvent dlqEvent() {
        return dlqEvent;
    }
}
