package com.marketdata.datalake.serde;

import com.marketdata.datalake.model.ArchiveCandleRecord;
import com.marketdata.datalake.model.DlqEvent;

import java.io.Serializable;

/**
 * Carries either a successfully parsed+validated {@link ArchiveCandleRecord} or a
 * {@link DlqEvent} describing why the raw Kafka record could not be used -
 * exactly one of the two fields is non-null. Used as the output type of
 * {@link ArchiveRecordDeserializationSchema} so that parse failures (malformed
 * JSON, unsupported schema version, etc.) can be routed to the dead-letter topic
 * downstream without ever throwing out of the deserializer, which would otherwise
 * fail the whole Flink job on a single bad record.
 */
public final class ParsedEnvelope implements Serializable {

    private static final long serialVersionUID = 1L;

    private final ArchiveCandleRecord record;
    private final DlqEvent dlqEvent;

    private ParsedEnvelope(ArchiveCandleRecord record, DlqEvent dlqEvent) {
        this.record = record;
        this.dlqEvent = dlqEvent;
    }

    public static ParsedEnvelope ofRecord(ArchiveCandleRecord record) {
        return new ParsedEnvelope(record, null);
    }

    public static ParsedEnvelope ofDlq(DlqEvent dlqEvent) {
        return new ParsedEnvelope(null, dlqEvent);
    }

    public boolean isValid() {
        return record != null;
    }

    public ArchiveCandleRecord record() {
        return record;
    }

    public DlqEvent dlqEvent() {
        return dlqEvent;
    }
}
