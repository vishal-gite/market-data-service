package com.marketdata.historical.manifest;

import com.marketdata.config.kafka.KafkaTopicProperties;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Publishes {@link DatasetManifestEvent}s to the dataset-manifest Kafka topic (Capability I /
 * Phase 3 Task 4.4). Deliberately invoked on-demand (via
 * {@code POST /api/v1/historical/jobs/{jobId}/manifest/publish}) rather than auto-wired into
 * the existing backfill job-completion state machine — the audit explicitly flagged automatic
 * publish-on-completion wiring as the higher-risk part of this capability, to be scoped once
 * an actual S3-side consumer contract is negotiated. This publisher and the event schema are
 * the full, usable contract; only the trigger point is deferred.
 */
@Component
public class KafkaDatasetManifestEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(KafkaDatasetManifestEventPublisher.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String targetTopic;

    public KafkaDatasetManifestEventPublisher(
            @Qualifier("durableKafkaTemplate") KafkaTemplate<String, Object> kafkaTemplate,
            KafkaTopicProperties topicProperties
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.targetTopic = topicProperties.datasetManifest();
    }

    /** Publishes every event derived from the manifest (see {@link DatasetManifestEventFactory}). */
    public List<CompletableFuture<Void>> publish(DatasetManifest manifest) {
        return DatasetManifestEventFactory.eventsFor(manifest).stream()
                .map(this::publishEvent)
                .toList();
    }

    private CompletableFuture<Void> publishEvent(DatasetManifestEvent event) {
        ProducerRecord<String, Object> record = new ProducerRecord<>(targetTopic, event.datasetId(), event);
        return kafkaTemplate.send(record).handle((result, ex) -> {
            if (ex != null) {
                log.error("Failed to publish dataset manifest event {} for datasetId={} jobId={}",
                        event.eventType(), event.datasetId(), event.jobId(), ex);
                throw new RuntimeException("Dataset manifest event publish failed", ex);
            }
            log.info("Published dataset manifest event {} for datasetId={} jobId={}",
                    event.eventType(), event.datasetId(), event.jobId());
            return null;
        });
    }
}
