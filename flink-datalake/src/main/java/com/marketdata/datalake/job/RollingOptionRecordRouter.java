package com.marketdata.datalake.job;

import com.marketdata.datalake.model.ArchiveRollingOptionRecord;
import com.marketdata.datalake.model.DlqEvent;
import com.marketdata.datalake.serde.RollingOptionParsedEnvelope;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * Splits the deserializer's {@link RollingOptionParsedEnvelope} stream into a main output of
 * valid {@link ArchiveRollingOptionRecord}s (forwarded to the Iceberg sink) and a side output of
 * {@link DlqEvent}s (forwarded to the dead-letter Kafka topic) -- Batch 8, closes KI-50. Mirrors
 * {@link RecordRouter}; a separate class (rather than making {@code RecordRouter} generic) keeps
 * each pipeline's {@code OutputTag} and type information independent.
 */
public final class RollingOptionRecordRouter
        extends ProcessFunction<RollingOptionParsedEnvelope, ArchiveRollingOptionRecord> {

    private static final long serialVersionUID = 1L;

    public static final OutputTag<DlqEvent> DLQ_TAG =
            new OutputTag<>("rolling-option-archive-dlq", TypeInformation.of(DlqEvent.class));

    @Override
    public void processElement(
            RollingOptionParsedEnvelope envelope, Context ctx, Collector<ArchiveRollingOptionRecord> out) {
        if (envelope.isValid()) {
            out.collect(envelope.record());
        } else {
            ctx.output(DLQ_TAG, envelope.dlqEvent());
        }
    }
}
