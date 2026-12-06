package com.marketdata.historical.dataset;

import com.marketdata.config.kafka.KafkaTopicProperties;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkaResearchDatasetRevisionEventPublisherTest {

    @Test
    void publishesToConfiguredTopicKeyedByResearchDatasetId() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, Object> kafkaTemplate = mock(KafkaTemplate.class);
        KafkaTopicProperties topics = new KafkaTopicProperties("normalized", "1m", "dlq", "events");
        @SuppressWarnings("unchecked")
        SendResult<String, Object> sendResult = mock(SendResult.class);
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(sendResult));

        KafkaResearchDatasetRevisionEventPublisher publisher =
                new KafkaResearchDatasetRevisionEventPublisher(kafkaTemplate, topics);
        ResearchDatasetRevisionEvent event = event();

        publisher.publish(event).join();

        verify(kafkaTemplate, times(1)).send(org.mockito.ArgumentMatchers.<ProducerRecord<String, Object>>argThat(record ->
                record.topic().equals("marketdata.historical.research-dataset-revision")
                        && record.key().equals(event.researchDatasetId().toString())));
    }

    @Test
    void propagatesFailureWhenKafkaSendFails() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, Object> kafkaTemplate = mock(KafkaTemplate.class);
        KafkaTopicProperties topics = new KafkaTopicProperties("normalized", "1m", "dlq", "events");
        CompletableFuture<SendResult<String, Object>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("broker unavailable"));
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(failed);

        KafkaResearchDatasetRevisionEventPublisher publisher =
                new KafkaResearchDatasetRevisionEventPublisher(kafkaTemplate, topics);

        CompletableFuture<Void> result = publisher.publish(event());
        assertThrows(CompletionException.class, result::join);
    }

    private static ResearchDatasetRevisionEvent event() {
        Instant from = Instant.parse("2025-01-01T03:45:00Z");
        Instant to = Instant.parse("2025-01-02T10:00:00Z");
        return new ResearchDatasetRevisionEvent(
                UUID.randomUUID(), ResearchDatasetRevisionEventType.REVISION_PUBLISHED,
                UUID.randomUUID(), 1, 1, RevisionCompletenessStatus.COMPLETE, from, to, "hash", Instant.now());
    }
}
