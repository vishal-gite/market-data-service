package com.marketdata.historical.manifest;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.config.kafka.KafkaTopicProperties;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.historical.repository.ArchivePublicationCounts;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkaDatasetManifestEventPublisherTest {

    @Test
    void publishesOneRecordPerDerivedEventToConfiguredTopicKeyedByDatasetId() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, Object> kafkaTemplate = mock(KafkaTemplate.class);
        KafkaTopicProperties topics = new KafkaTopicProperties("normalized", "1m", "dlq", "events");
        RecordMetadata recordMetadata = mock(RecordMetadata.class);
        @SuppressWarnings("unchecked")
        SendResult<String, Object> sendResult = mock(SendResult.class);
        when(sendResult.getRecordMetadata()).thenReturn(recordMetadata);
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(sendResult));

        KafkaDatasetManifestEventPublisher publisher = new KafkaDatasetManifestEventPublisher(kafkaTemplate, topics);
        DatasetManifest manifest = completeManifest();

        publisher.publish(manifest).forEach(CompletableFuture::join);

        verify(kafkaTemplate, times(2)).send(org.mockito.ArgumentMatchers.<ProducerRecord<String, Object>>argThat(record ->
                record.topic().equals("marketdata.historical.dataset-manifest")
                        && record.key().equals(manifest.datasetId())));
    }

    @Test
    void propagatesFailureWhenKafkaSendFails() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, Object> kafkaTemplate = mock(KafkaTemplate.class);
        KafkaTopicProperties topics = new KafkaTopicProperties("normalized", "1m", "dlq", "events");
        CompletableFuture<SendResult<String, Object>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("broker unavailable"));
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(failed);

        KafkaDatasetManifestEventPublisher publisher = new KafkaDatasetManifestEventPublisher(kafkaTemplate, topics);
        DatasetManifest manifest = completeManifest();

        List<CompletableFuture<Void>> futures = publisher.publish(manifest);
        assertThrows(CompletionException.class, () -> futures.get(0).join());
    }

    private static DatasetManifest completeManifest() {
        Instant from = Instant.parse("2025-01-01T03:45:00Z");
        Instant to = Instant.parse("2025-01-02T10:00:00Z");
        return new DatasetManifest(
                DatasetManifest.datasetIdFor(256265L, HistoricalInterval.MINUTE, from, to),
                1,
                DatasetManifest.CURRENT_SCHEMA_VERSION,
                UUID.randomUUID(),
                256265L,
                "NIFTY",
                false,
                MarketSegment.NSE_EQUITY,
                "KITE",
                UUID.randomUUID(),
                HistoricalInterval.MINUTE,
                from,
                to,
                10,
                0,
                0,
                1000L,
                DatasetCompletenessStatus.COMPLETE,
                MissingDataEvaluationStatus.EVALUATED,
                List.of(),
                from,
                Instant.now(),
                new ArchivePublicationCounts(10, 10, 0),
                IcebergArchiveCommitStatus.COMMITTED
        );
    }
}
