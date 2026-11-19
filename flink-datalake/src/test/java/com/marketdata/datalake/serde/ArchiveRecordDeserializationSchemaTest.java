package com.marketdata.datalake.serde;

import com.marketdata.datalake.model.ArchiveCandleRecord;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class ArchiveRecordDeserializationSchemaTest {

    private final ArchiveRecordDeserializationSchema schema = new ArchiveRecordDeserializationSchema();

    @Test
    void deserializesValidJsonIntoRecord() throws Exception {
        ArchiveCandleRecord original = sampleRecord();
        byte[] json = ArchiveJsonMapper.get().writeValueAsBytes(original);
        ConsumerRecord<byte[], byte[]> consumerRecord =
                new ConsumerRecord<>("marketdata.historical.archive", 0, 10L, null, json);

        List<ParsedEnvelope> collected = collect(consumerRecord);

        assertThat(collected).hasSize(1);
        assertThat(collected.get(0).isValid()).isTrue();
        assertThat(collected.get(0).record().getCanonicalInstrumentId())
                .isEqualTo(original.getCanonicalInstrumentId());
    }

    @Test
    void routesMalformedJsonToDlq() throws Exception {
        byte[] garbage = "{not-valid-json".getBytes(StandardCharsets.UTF_8);
        ConsumerRecord<byte[], byte[]> consumerRecord =
                new ConsumerRecord<>("marketdata.historical.archive", 2, 7L, null, garbage);

        List<ParsedEnvelope> collected = collect(consumerRecord);

        assertThat(collected).hasSize(1);
        assertThat(collected.get(0).isValid()).isFalse();
        assertThat(collected.get(0).dlqEvent().getSourcePartition()).isEqualTo(2);
        assertThat(collected.get(0).dlqEvent().getSourceOffset()).isEqualTo(7L);
        assertThat(collected.get(0).dlqEvent().getRawPayload()).isEqualTo("{not-valid-json");
    }

    @Test
    void routesSemanticallyInvalidRecordToDlq() throws Exception {
        ArchiveCandleRecord invalid = sampleRecord();
        invalid.setVolume(-10L); // fails ArchiveRecordValidator
        byte[] json = ArchiveJsonMapper.get().writeValueAsBytes(invalid);
        ConsumerRecord<byte[], byte[]> consumerRecord =
                new ConsumerRecord<>("marketdata.historical.archive", 0, 1L, null, json);

        List<ParsedEnvelope> collected = collect(consumerRecord);

        assertThat(collected).hasSize(1);
        assertThat(collected.get(0).isValid()).isFalse();
        assertThat(collected.get(0).dlqEvent().getFailureReason()).contains("volume");
    }

    private List<ParsedEnvelope> collect(ConsumerRecord<byte[], byte[]> consumerRecord) {
        List<ParsedEnvelope> collected = new ArrayList<>();
        schema.deserialize(consumerRecord, new Collector<ParsedEnvelope>() {
            @Override
            public void collect(ParsedEnvelope record) {
                collected.add(record);
            }

            @Override
            public void close() {
                // no-op
            }
        });
        return collected;
    }

    private ArchiveCandleRecord sampleRecord() {
        ArchiveCandleRecord record = new ArchiveCandleRecord();
        record.setSchemaVersion(1);
        record.setRecordId(UUID.randomUUID().toString());
        record.setCanonicalInstrumentId(UUID.randomUUID().toString());
        record.setProvider("DHAN");
        record.setProviderInstrumentToken(987654L);
        record.setExchange("NSE");
        record.setSegment("EQ");
        record.setTradingSymbol("TCS");
        record.setInterval("DAY");
        Instant start = Instant.parse("2024-02-01T09:15:00Z");
        record.setBucketStartTime(start);
        record.setBucketEndTime(start.plusSeconds(86400));
        record.setOpen(new BigDecimal("3500.00"));
        record.setHigh(new BigDecimal("3550.00"));
        record.setLow(new BigDecimal("3490.00"));
        record.setClose(new BigDecimal("3510.00"));
        record.setVolume(500_000L);
        record.setOpenInterest(null);
        record.setSourceJobId(UUID.randomUUID().toString());
        record.setSourceChunkId(UUID.randomUUID().toString());
        record.setIngestedAt(Instant.now());
        record.setSourceSystem("s1-historical-backfill");
        return record;
    }
}
