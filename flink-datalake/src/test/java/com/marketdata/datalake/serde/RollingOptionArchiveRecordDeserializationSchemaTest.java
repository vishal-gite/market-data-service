package com.marketdata.datalake.serde;

import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class RollingOptionArchiveRecordDeserializationSchemaTest {

    private final RollingOptionArchiveRecordDeserializationSchema schema =
            new RollingOptionArchiveRecordDeserializationSchema();

    @Test
    void flattensAChunkOfTwoValidObservationsIntoTwoRecords() throws Exception {
        String json = sampleEventJson(List.of(
                observationJson("ATM", "CE", "2024-01-01T09:15:00Z"),
                observationJson("ATM+1", "CE", "2024-01-01T09:16:00Z")));
        ConsumerRecord<byte[], byte[]> consumerRecord = new ConsumerRecord<>(
                "marketdata.historical.rolling-option-archive", 0, 10L, null, json.getBytes(StandardCharsets.UTF_8));

        List<RollingOptionParsedEnvelope> collected = collect(consumerRecord);

        assertThat(collected).hasSize(2);
        assertThat(collected).allMatch(RollingOptionParsedEnvelope::isValid);
        assertThat(collected.get(0).record().getStrikeLabel()).isEqualTo("ATM");
        assertThat(collected.get(1).record().getStrikeLabel()).isEqualTo("ATM+1");
        // Same content -> same deterministic recordId across repeated parses (idempotent).
        List<RollingOptionParsedEnvelope> collectedAgain = collect(consumerRecord);
        assertThat(collectedAgain.get(0).record().getRecordId()).isEqualTo(collected.get(0).record().getRecordId());
    }

    @Test
    void routesOnlyTheInvalidObservationInAMixedChunkToDlq() throws Exception {
        String json = sampleEventJson(List.of(
                observationJson("ATM", "CE", "2024-01-01T09:15:00Z"),
                observationJsonWithNegativeVolume("ATM+1", "CE", "2024-01-01T09:16:00Z")));
        ConsumerRecord<byte[], byte[]> consumerRecord = new ConsumerRecord<>(
                "marketdata.historical.rolling-option-archive", 0, 11L, null, json.getBytes(StandardCharsets.UTF_8));

        List<RollingOptionParsedEnvelope> collected = collect(consumerRecord);

        assertThat(collected).hasSize(2);
        assertThat(collected.get(0).isValid()).isTrue();
        assertThat(collected.get(1).isValid()).isFalse();
        assertThat(collected.get(1).dlqEvent().getFailureReason()).contains("negative volume");
    }

    @Test
    void routesMalformedJsonToASingleDlqEnvelope() throws Exception {
        byte[] garbage = "{not-valid-json".getBytes(StandardCharsets.UTF_8);
        ConsumerRecord<byte[], byte[]> consumerRecord =
                new ConsumerRecord<>("marketdata.historical.rolling-option-archive", 2, 7L, null, garbage);

        List<RollingOptionParsedEnvelope> collected = collect(consumerRecord);

        assertThat(collected).hasSize(1);
        assertThat(collected.get(0).isValid()).isFalse();
        assertThat(collected.get(0).dlqEvent().getSourcePartition()).isEqualTo(2);
        assertThat(collected.get(0).dlqEvent().getSourceOffset()).isEqualTo(7L);
    }

    @Test
    void routesALiteralNullJsonEnvelopeToDlqWithoutThrowing() throws Exception {
        byte[] nullJson = "null".getBytes(StandardCharsets.UTF_8);
        ConsumerRecord<byte[], byte[]> consumerRecord =
                new ConsumerRecord<>("marketdata.historical.rolling-option-archive", 3, 9L, null, nullJson);

        List<RollingOptionParsedEnvelope> collected = collect(consumerRecord);

        assertThat(collected).hasSize(1);
        assertThat(collected.get(0).isValid()).isFalse();
        assertThat(collected.get(0).dlqEvent().getFailureReason()).contains("null rolling-option archive event envelope");
    }

    @Test
    void routesOnlyTheNullObservationEntryToDlqAndKeepsValidSiblings() throws Exception {
        String json = sampleEventJson(List.of(
                observationJson("ATM", "CE", "2024-01-01T09:15:00Z"),
                "null"));
        ConsumerRecord<byte[], byte[]> consumerRecord = new ConsumerRecord<>(
                "marketdata.historical.rolling-option-archive", 0, 12L, null, json.getBytes(StandardCharsets.UTF_8));

        List<RollingOptionParsedEnvelope> collected = collect(consumerRecord);

        assertThat(collected).hasSize(2);
        assertThat(collected.get(0).isValid()).isTrue();
        assertThat(collected.get(0).record().getStrikeLabel()).isEqualTo("ATM");
        assertThat(collected.get(1).isValid()).isFalse();
        assertThat(collected.get(1).dlqEvent().getFailureReason()).contains("null observation entry");
    }

    @Test
    void emitsNothingForAZeroObservationChunk() throws Exception {
        String json = sampleEventJson(List.of());
        ConsumerRecord<byte[], byte[]> consumerRecord = new ConsumerRecord<>(
                "marketdata.historical.rolling-option-archive", 0, 1L, null, json.getBytes(StandardCharsets.UTF_8));

        assertThat(collect(consumerRecord)).isEmpty();
    }

    private List<RollingOptionParsedEnvelope> collect(ConsumerRecord<byte[], byte[]> consumerRecord) {
        List<RollingOptionParsedEnvelope> collected = new ArrayList<>();
        schema.deserialize(consumerRecord, new Collector<RollingOptionParsedEnvelope>() {
            @Override
            public void collect(RollingOptionParsedEnvelope record) {
                collected.add(record);
            }

            @Override
            public void close() {
                // no-op
            }
        });
        return collected;
    }

    private String sampleEventJson(List<String> observationJsons) {
        return """
            {
              "logicalEventId": "%s",
              "rollingSeriesId": "%s",
              "datasetCategory": "ATM_RELATIVE_ROLLING_OPTION",
              "sourceJobId": "%s",
              "sourceChunkId": "%s",
              "schemaVersion": 1,
              "intervalMinutes": 5,
              "observations": [%s],
              "publishedIntentAt": "2024-01-01T09:00:00Z"
            }
            """.formatted(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                String.join(",", observationJsons));
    }

    private String observationJson(String strike, String optionType, String observationTime) {
        return """
            {
              "underlyingSecurityId": "13",
              "exchangeSegment": "NSE_FNO",
              "instrumentType": "OPTIDX",
              "expiryFlag": "CURRENT",
              "expiryCode": 0,
              "strike": "%s",
              "optionType": "%s",
              "observationTime": "%s",
              "open": 100.00,
              "high": 110.00,
              "low": 95.00,
              "close": 105.00,
              "volume": 5000,
              "openInterest": 1200,
              "actualStrike": 22000.00,
              "underlyingSpot": 21980.50,
              "impliedVolatility": 0.1852,
              "sourceProvider": "DHAN"
            }
            """.formatted(strike, optionType, observationTime);
    }

    private String observationJsonWithNegativeVolume(String strike, String optionType, String observationTime) {
        return """
            {
              "underlyingSecurityId": "13",
              "exchangeSegment": "NSE_FNO",
              "instrumentType": "OPTIDX",
              "expiryFlag": "CURRENT",
              "expiryCode": 0,
              "strike": "%s",
              "optionType": "%s",
              "observationTime": "%s",
              "volume": -1,
              "sourceProvider": "DHAN"
            }
            """.formatted(strike, optionType, observationTime);
    }
}
