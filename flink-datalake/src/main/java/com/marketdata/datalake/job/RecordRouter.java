package com.marketdata.datalake.job;

import com.marketdata.datalake.model.ArchiveCandleRecord;
import com.marketdata.datalake.model.DlqEvent;
import com.marketdata.datalake.serde.ParsedEnvelope;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * Splits the deserializer's {@link ParsedEnvelope} stream into a main output of
 * valid {@link ArchiveCandleRecord}s (forwarded to the Iceberg sink) and a side
 * output of {@link DlqEvent}s (forwarded to the dead-letter Kafka topic).
 */
public final class RecordRouter extends ProcessFunction<ParsedEnvelope, ArchiveCandleRecord> {

    private static final long serialVersionUID = 1L;

    public static final OutputTag<DlqEvent> DLQ_TAG =
            new OutputTag<>("archive-dlq", TypeInformation.of(DlqEvent.class));

    @Override
    public void processElement(ParsedEnvelope envelope, Context ctx, Collector<ArchiveCandleRecord> out) {
        if (envelope.isValid()) {
            out.collect(envelope.record());
        } else {
            ctx.output(DLQ_TAG, envelope.dlqEvent());
        }
    }
}
