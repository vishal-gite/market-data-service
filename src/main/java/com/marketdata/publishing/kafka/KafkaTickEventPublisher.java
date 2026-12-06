package com.marketdata.publishing.kafka;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.config.kafka.KafkaTopicProperties;
import com.marketdata.publishing.circuitbreaker.CircuitBreakerOpenException;
import com.marketdata.publishing.circuitbreaker.PublisherCircuitBreaker;
import com.marketdata.publishing.dlq.PublishingDlqHandler;
import com.marketdata.publishing.metrics.PublishedEventType;
import com.marketdata.publishing.metrics.PublishingMetricsRecorder;
import com.marketdata.publishing.model.MarketEventEnvelope;
import com.marketdata.publishing.model.PublishReceipt;
import org.apache.kafka.clients.producer.ProducerRecord;
import com.marketdata.observability.tracing.KafkaTraceHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;

@Component
public class KafkaTickEventPublisher implements KafkaEventPublisher<NormalizedTick> {

    private static final Logger log = LoggerFactory.getLogger(KafkaTickEventPublisher.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String targetTopic;
    private final PublisherCircuitBreaker circuitBreaker;
    private final PublishingMetricsRecorder metrics;
    private final PublishingDlqHandler dlqHandler;

    public KafkaTickEventPublisher(
            @Qualifier("tickKafkaTemplate") KafkaTemplate<String, Object> kafkaTemplate,
            KafkaTopicProperties topicProperties,
            PublisherCircuitBreaker circuitBreaker,
            PublishingMetricsRecorder metrics,
            PublishingDlqHandler dlqHandler
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.targetTopic = topicProperties.normalizedTicks();
        this.circuitBreaker = circuitBreaker;
        this.metrics = metrics;
        this.dlqHandler = dlqHandler;
    }

    @Override
    public CompletableFuture<PublishReceipt> publish(MarketEventEnvelope<NormalizedTick> envelope) {
        if (!circuitBreaker.allowExecution()) {
            metrics.recordDroppedDueToCircuitBreaker();
            return CompletableFuture.failedFuture(
                    new CircuitBreakerOpenException("Tick publisher circuit breaker is OPEN. Fast dropping tick.")
            );
        }

        long startNanos = System.nanoTime();
        long token = envelope.metadata().instrumentToken();
        String partitionKey = PartitionKeyResolver.resolve(envelope.metadata(), metrics);

        ProducerRecord<String, Object> record = new ProducerRecord<>(targetTopic, partitionKey, envelope);
        KafkaTraceHeaders.add(record.headers(), envelope.metadata().traceId());

        CompletableFuture<SendResult<String, Object>> sendFuture = kafkaTemplate.send(record);

        return sendFuture.handle((result, ex) -> {
            long latencyMicros = (System.nanoTime() - startNanos) / 1_000;
            metrics.recordPublishLatency(latencyMicros);

            if (ex != null) {
                circuitBreaker.recordFailure();
                metrics.recordPublishFailed(PublishedEventType.TICK);
                log.error("CRITICAL: Failed to publish tick to Kafka for token: {}. Spooling to disk to avoid silent loss.",
                        token, ex);
                dlqHandler.routeToFallback(envelope, ex);
                throw new RuntimeException("Kafka tick publish failure", ex);
            }

            circuitBreaker.recordSuccess();
            metrics.recordPublishSuccess(PublishedEventType.TICK);

            var metadata = result.getRecordMetadata();
            return new PublishReceipt(
                    token,
                    metadata.topic(),
                    metadata.partition(),
                    metadata.offset(),
                    latencyMicros * 1_000,
                    Instant.now()
            );
        });
    }
}