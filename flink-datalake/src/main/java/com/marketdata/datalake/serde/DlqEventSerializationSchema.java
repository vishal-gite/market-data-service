package com.marketdata.datalake.serde;

import com.marketdata.datalake.model.DlqEvent;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;

/**
 * Serializes {@link DlqEvent}s to the dead-letter Kafka topic as JSON. Keyed by
 * source topic+partition so related failures from the same source partition stay
 * ordered relative to each other, which is useful when triaging a bad batch.
 */
public final class DlqEventSerializationSchema implements KafkaRecordSerializationSchema<DlqEvent> {

    private static final long serialVersionUID = 1L;

    private static final Logger log = LoggerFactory.getLogger(DlqEventSerializationSchema.class);

    private final String topic;

    public DlqEventSerializationSchema(String topic) {
        this.topic = topic;
    }

    @Override
    public ProducerRecord<byte[], byte[]> serialize(DlqEvent element, KafkaSinkContext context, Long timestamp) {
        byte[] key = (element.getSourceTopic() + "-" + element.getSourcePartition())
                .getBytes(StandardCharsets.UTF_8);
        byte[] value;
        try {
            value = ArchiveJsonMapper.get().writeValueAsBytes(element);
        } catch (Exception e) {
            // Must never throw out of a Kafka sink serializer (would fail the job);
            // fall back to a minimal safe payload describing the serialization failure itself.
            log.error("Failed to serialize DLQ event, emitting fallback payload: {}", e.toString());
            value = ("{\"failureReason\":\"dlq-serialization-error: " + e
                    + "\",\"sourceTopic\":\"" + element.getSourceTopic() + "\"}")
                    .getBytes(StandardCharsets.UTF_8);
        }
        return new ProducerRecord<>(topic, null, key, value);
    }
}
