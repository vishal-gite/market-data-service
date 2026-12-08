package com.marketdata.historical.rollingoption;

import com.marketdata.config.kafka.KafkaTopicProperties;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Mirrors {@code HistoricalArchiveOutboxDispatcher}'s dual-path design (fast-path nudge +
 * scheduled sweep with stale-claim reclaim) for {@code rolling_option_publication_outbox}
 * (Batch 4 / Task 2.3/2.4). Delivery is at-least-once: {@code logicalEventId} (deterministic
 * from source chunk + schema version, never random) is the idempotency key downstream
 * consumers de-duplicate by.
 */
@Component
public class RollingOptionOutboxDispatcher {

    private static final Logger log = LoggerFactory.getLogger(RollingOptionOutboxDispatcher.class);

    private final RollingOptionOutboxRepository outboxRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String archiveTopic;
    private final int maxAttempts;
    private final int sweepBatchSize;
    private final long publishAckTimeoutSeconds;

    public RollingOptionOutboxDispatcher(
            RollingOptionOutboxRepository outboxRepository,
            @Qualifier("durableKafkaTemplate") KafkaTemplate<String, Object> kafkaTemplate,
            KafkaTopicProperties topicProperties,
            @Value("${marketdata.historical.rolling-option.outbox.max-attempts:10}") int maxAttempts,
            @Value("${marketdata.historical.rolling-option.outbox.sweep-batch-size:200}") int sweepBatchSize,
            @Value("${marketdata.historical.rolling-option.outbox.publish-ack-timeout-seconds:10}") long publishAckTimeoutSeconds
    ) {
        this.outboxRepository = outboxRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.archiveTopic = topicProperties.rollingOptionArchive();
        this.maxAttempts = maxAttempts;
        this.sweepBatchSize = sweepBatchSize;
        this.publishAckTimeoutSeconds = publishAckTimeoutSeconds;
    }

    public void dispatchNow(UUID logicalEventId) {
        outboxRepository.claimByLogicalEventId(logicalEventId).ifPresent(this::dispatch);
    }

    @Scheduled(fixedDelayString = "${marketdata.historical.rolling-option.outbox.sweep-interval-ms:15000}")
    public void sweepPending() {
        List<RollingOptionOutboxEntry> batch = outboxRepository.claimBatch(sweepBatchSize);
        if (batch.isEmpty()) {
            return;
        }
        log.info("Rolling-option archive outbox sweep claimed {} pending row(s) for dispatch", batch.size());
        for (RollingOptionOutboxEntry entry : batch) {
            dispatch(entry);
        }
    }

    private void dispatch(RollingOptionOutboxEntry entry) {
        RollingOptionArchiveEvent event = entry.payload();
        try {
            SendResult<String, Object> receipt = kafkaTemplate
                    .send(archiveTopic, event.rollingSeriesId().toString(), event)
                    .get(publishAckTimeoutSeconds, TimeUnit.SECONDS);
            RecordMetadata metadata = receipt.getRecordMetadata();
            log.debug("Published rolling-option archive event {} (series {}, chunk {}): "
                            + "topic={}, partition={}, offset={}",
                    event.logicalEventId(), event.rollingSeriesId(), event.sourceChunkId(),
                    metadata.topic(), metadata.partition(), metadata.offset());
            outboxRepository.markPublished(entry.logicalEventId());
        } catch (Exception e) {
            log.error("Failed to dispatch rolling-option archive outbox row {} (series {}, attempt {}): {}",
                    entry.logicalEventId(), event.rollingSeriesId(), entry.attemptCount() + 1, e.toString());
            outboxRepository.markFailed(entry.logicalEventId(), e.toString(), maxAttempts);
        }
    }
}
