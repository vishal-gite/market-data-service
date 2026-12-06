package com.marketdata.historical.dataset;

import com.marketdata.config.kafka.KafkaTopicProperties;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

/**
 * Publishes {@link ResearchDatasetRevisionEvent}s to the research-dataset-revision Kafka topic
 * (Batch 5.4). Mirrors {@code KafkaDatasetManifestEventPublisher}'s conventions exactly.
 */
@Component
public class KafkaResearchDatasetRevisionEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(KafkaResearchDatasetRevisionEventPublisher.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String targetTopic;

    public KafkaResearchDatasetRevisionEventPublisher(
            @Qualifier("durableKafkaTemplate") KafkaTemplate<String, Object> kafkaTemplate,
            KafkaTopicProperties topicProperties
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.targetTopic = topicProperties.researchDatasetRevision();
    }

    /** Partition key is {@code researchDatasetId}, preserving revision ordering per dataset. */
    public CompletableFuture<Void> publish(ResearchDatasetRevisionEvent event) {
        ProducerRecord<String, Object> record = new ProducerRecord<>(
                targetTopic, event.researchDatasetId().toString(), event);
        return kafkaTemplate.send(record).handle((result, ex) -> {
            if (ex != null) {
                log.error("Failed to publish research dataset revision event {} for researchDatasetId={} revision={}",
                        event.eventType(), event.researchDatasetId(), event.revisionNumber(), ex);
                throw new RuntimeException("Research dataset revision event publish failed", ex);
            }
            log.info("Published research dataset revision event {} for researchDatasetId={} revision={}",
                    event.eventType(), event.researchDatasetId(), event.revisionNumber());
            return null;
        });
    }
}
