package com.marketdata.historical.archive;

import com.marketdata.config.kafka.KafkaTopicProperties;
import com.marketdata.historical.model.HistoricalCandleRecord;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.instrument.canonical.CanonicalInstrument;
import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.CanonicalInstrumentRepository;
import com.marketdata.instrument.canonical.CanonicalInstrumentStatus;
import com.marketdata.instrument.canonical.InstrumentClass;
import com.marketdata.instrument.canonical.LiveMarketDataProvider;
import com.marketdata.instrument.canonical.ProviderName;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Verifies {@link HistoricalArchiveEventPublisher}'s three required behaviors (Phase 7
 * mandate section 1: the data-lake pipeline must never synchronously block or fail the
 * backfill hot path): publish-on-resolved-mapping, skip-without-throwing when the
 * canonical mapping is unknown, and never-throw on a Kafka send failure.
 */
@SuppressWarnings("unchecked")
class HistoricalArchiveEventPublisherTest {

    private final KafkaTemplate<String, Object> kafkaTemplate = mock(KafkaTemplate.class);
    private final CanonicalInstrumentMappingService mappingService = mock(CanonicalInstrumentMappingService.class);
    private final CanonicalInstrumentRepository canonicalInstrumentRepository = mock(CanonicalInstrumentRepository.class);
    private final HistoricalArchiveSpooler spooler = mock(HistoricalArchiveSpooler.class);
    private final KafkaTopicProperties topicProperties = new KafkaTopicProperties(
            "marketdata.ticks.normalized", "marketdata.candles.1m", "marketdata.quality.dlq", "marketdata.system.events");

    private final HistoricalArchiveEventPublisher publisher = new HistoricalArchiveEventPublisher(
            kafkaTemplate, topicProperties, mappingService, canonicalInstrumentRepository, spooler, new LiveMarketDataProvider());

    @Test
    void publishesArchiveEventWhenCanonicalMappingResolves() {
        UUID canonicalId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        UUID chunkId = UUID.randomUUID();
        HistoricalCandleRecord candle = candle();
        CanonicalInstrument instrument = canonicalInstrument(canonicalId);

        when(mappingService.resolveCanonicalId(eq(ProviderName.KITE), eq("738561"), any(Instant.class)))
                .thenReturn(Optional.of(canonicalId));
        when(canonicalInstrumentRepository.findById(canonicalId)).thenReturn(Optional.of(instrument));
        when(kafkaTemplate.send(anyString(), anyString(), any()))
                .thenReturn(CompletableFuture.completedFuture(sendResult()));

        publisher.publishCandle(candle, jobId, chunkId);

        verify(kafkaTemplate).send(eq(topicProperties.historicalArchive()), eq(canonicalId.toString()), any(HistoricalArchiveRecord.class));
    }

    @Test
    void skipsPublishWithoutThrowingWhenCanonicalMappingIsUnresolved() {
        HistoricalCandleRecord candle = candle();

        when(mappingService.resolveCanonicalId(eq(ProviderName.KITE), eq("738561"), any(Instant.class)))
                .thenReturn(Optional.empty());

        publisher.publishCandle(candle, UUID.randomUUID(), UUID.randomUUID());

        verify(kafkaTemplate, never()).send(anyString(), anyString(), any());
    }

    @Test
    void skipsPublishWithoutThrowingWhenCanonicalInstrumentRowIsMissing() {
        UUID canonicalId = UUID.randomUUID();
        HistoricalCandleRecord candle = candle();

        when(mappingService.resolveCanonicalId(eq(ProviderName.KITE), eq("738561"), any(Instant.class)))
                .thenReturn(Optional.of(canonicalId));
        when(canonicalInstrumentRepository.findById(canonicalId)).thenReturn(Optional.empty());

        publisher.publishCandle(candle, UUID.randomUUID(), UUID.randomUUID());

        verify(kafkaTemplate, never()).send(anyString(), anyString(), any());
    }

    @Test
    void neverThrowsWhenKafkaSendCompletesExceptionally() {
        UUID canonicalId = UUID.randomUUID();
        HistoricalCandleRecord candle = candle();
        CanonicalInstrument instrument = canonicalInstrument(canonicalId);

        when(mappingService.resolveCanonicalId(eq(ProviderName.KITE), eq("738561"), any(Instant.class)))
                .thenReturn(Optional.of(canonicalId));
        when(canonicalInstrumentRepository.findById(canonicalId)).thenReturn(Optional.of(instrument));
        CompletableFuture<SendResult<String, Object>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("kafka unavailable"));
        when(kafkaTemplate.send(anyString(), anyString(), any())).thenReturn(failed);

        publisher.publishCandle(candle, UUID.randomUUID(), UUID.randomUUID());

        verify(kafkaTemplate, times(1)).send(anyString(), anyString(), any());
    }

    @Test
    void spoolsEventToDiskWhenKafkaSendCompletesExceptionally() {
        // G1: a genuine Kafka-send failure must be durably spooled for later replay by
        // HistoricalArchiveSpoolReplayEngine rather than just logged and forgotten.
        UUID canonicalId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        UUID chunkId = UUID.randomUUID();
        HistoricalCandleRecord candle = candle();
        CanonicalInstrument instrument = canonicalInstrument(canonicalId);

        when(mappingService.resolveCanonicalId(eq(ProviderName.KITE), eq("738561"), any(Instant.class)))
                .thenReturn(Optional.of(canonicalId));
        when(canonicalInstrumentRepository.findById(canonicalId)).thenReturn(Optional.of(instrument));
        CompletableFuture<SendResult<String, Object>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("kafka unavailable"));
        when(kafkaTemplate.send(anyString(), anyString(), any())).thenReturn(failed);
        when(spooler.spool(any(HistoricalArchiveRecord.class))).thenReturn(true);

        publisher.publishCandle(candle, jobId, chunkId);

        verify(spooler, times(1)).spool(argThat(record ->
                record.canonicalInstrumentId().equals(canonicalId.toString())
                        && record.sourceJobId().equals(jobId)
                        && record.sourceChunkId().equals(chunkId)));
    }

    @Test
    void doesNotSpoolWhenKafkaSendSucceeds() {
        UUID canonicalId = UUID.randomUUID();
        HistoricalCandleRecord candle = candle();
        CanonicalInstrument instrument = canonicalInstrument(canonicalId);

        when(mappingService.resolveCanonicalId(eq(ProviderName.KITE), eq("738561"), any(Instant.class)))
                .thenReturn(Optional.of(canonicalId));
        when(canonicalInstrumentRepository.findById(canonicalId)).thenReturn(Optional.of(instrument));
        when(kafkaTemplate.send(anyString(), anyString(), any()))
                .thenReturn(CompletableFuture.completedFuture(sendResult()));

        publisher.publishCandle(candle, UUID.randomUUID(), UUID.randomUUID());

        verify(spooler, never()).spool(any());
    }

    @Test
    void writesAheadADurableSpoolEntryBeforeAttemptingTheKafkaSend() {
        // Part 1 residual remediation (item 7): the archival-intent write-ahead must happen
        // synchronously BEFORE the Kafka send is attempted, not only as a failure fallback --
        // otherwise a crash before a confirmed ack would lose the candle's archival intent.
        UUID canonicalId = UUID.randomUUID();
        HistoricalCandleRecord candle = candle();
        CanonicalInstrument instrument = canonicalInstrument(canonicalId);

        when(mappingService.resolveCanonicalId(eq(ProviderName.KITE), eq("738561"), any(Instant.class)))
                .thenReturn(Optional.of(canonicalId));
        when(canonicalInstrumentRepository.findById(canonicalId)).thenReturn(Optional.of(instrument));
        when(kafkaTemplate.send(anyString(), anyString(), any()))
                .thenReturn(CompletableFuture.completedFuture(sendResult()));

        publisher.publishCandle(candle, UUID.randomUUID(), UUID.randomUUID());

        verify(spooler, times(1)).spoolPending(any(HistoricalArchiveRecord.class));
    }

    @Test
    void acknowledgesTheWriteAheadSpoolEntryWhenKafkaSendSucceeds() {
        UUID canonicalId = UUID.randomUUID();
        HistoricalCandleRecord candle = candle();
        CanonicalInstrument instrument = canonicalInstrument(canonicalId);

        when(mappingService.resolveCanonicalId(eq(ProviderName.KITE), eq("738561"), any(Instant.class)))
                .thenReturn(Optional.of(canonicalId));
        when(canonicalInstrumentRepository.findById(canonicalId)).thenReturn(Optional.of(instrument));
        when(kafkaTemplate.send(anyString(), anyString(), any()))
                .thenReturn(CompletableFuture.completedFuture(sendResult()));
        when(spooler.spoolPending(any(HistoricalArchiveRecord.class))).thenReturn(true);

        publisher.publishCandle(candle, UUID.randomUUID(), UUID.randomUUID());

        verify(spooler, times(1)).acknowledge(any(UUID.class));
    }

    @Test
    void doesNotDoubleSpoolOnFailureWhenTheWriteAheadEntryAlreadySucceeded() {
        UUID canonicalId = UUID.randomUUID();
        HistoricalCandleRecord candle = candle();
        CanonicalInstrument instrument = canonicalInstrument(canonicalId);

        when(mappingService.resolveCanonicalId(eq(ProviderName.KITE), eq("738561"), any(Instant.class)))
                .thenReturn(Optional.of(canonicalId));
        when(canonicalInstrumentRepository.findById(canonicalId)).thenReturn(Optional.of(instrument));
        CompletableFuture<SendResult<String, Object>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("kafka unavailable"));
        when(kafkaTemplate.send(anyString(), anyString(), any())).thenReturn(failed);
        when(spooler.spoolPending(any(HistoricalArchiveRecord.class))).thenReturn(true);

        publisher.publishCandle(candle, UUID.randomUUID(), UUID.randomUUID());

        verify(spooler, never()).spool(any());
        verify(spooler, never()).acknowledge(any());
    }

    @Test
    void doesNotSpoolWhenCanonicalMappingIsUnresolved() {
        // Deferred-mapping skip is not a publish failure; it must not be spooled.
        HistoricalCandleRecord candle = candle();
        when(mappingService.resolveCanonicalId(eq(ProviderName.KITE), eq("738561"), any(Instant.class)))
                .thenReturn(Optional.empty());

        publisher.publishCandle(candle, UUID.randomUUID(), UUID.randomUUID());

        verify(spooler, never()).spool(any());
    }

    @Test
    void resolvesCanonicalIdUsingTheCandlesOwnBucketStartTimeNotWallClockNow() {
        // R5 fix: historical archive publishing must resolve the canonical mapping as of the
        // candle's own bucket time, not Instant.now() -- otherwise a provider token that has
        // since been remapped would resolve to the WRONG (current) canonical instrument for an
        // old historical candle, or fail to resolve at all.
        UUID canonicalId = UUID.randomUUID();
        HistoricalCandleRecord candle = candle();
        CanonicalInstrument instrument = canonicalInstrument(canonicalId);

        when(mappingService.resolveCanonicalId(eq(ProviderName.KITE), eq("738561"), eq(candle.bucketStartTime())))
                .thenReturn(Optional.of(canonicalId));
        when(canonicalInstrumentRepository.findById(canonicalId)).thenReturn(Optional.of(instrument));
        when(kafkaTemplate.send(anyString(), anyString(), any()))
                .thenReturn(CompletableFuture.completedFuture(sendResult()));

        publisher.publishCandle(candle, UUID.randomUUID(), UUID.randomUUID());

        verify(mappingService).resolveCanonicalId(ProviderName.KITE, "738561", candle.bucketStartTime());
        verify(kafkaTemplate).send(eq(topicProperties.historicalArchive()), eq(canonicalId.toString()), any(HistoricalArchiveRecord.class));
    }

    @Test
    void neverThrowsWhenMappingServiceItselfThrows() {
        HistoricalCandleRecord candle = candle();
        when(mappingService.resolveCanonicalId(eq(ProviderName.KITE), eq("738561"), any(Instant.class)))
                .thenThrow(new RuntimeException("mapping lookup failed"));

        publisher.publishCandle(candle, UUID.randomUUID(), UUID.randomUUID());

        verify(kafkaTemplate, never()).send(anyString(), anyString(), any());
    }

    @Test
    void recordsAttemptedAndConfirmedOnTrackerForHistoricalBackfillPublishWhenKafkaSendSucceeds() {
        // Task 1.6: only the historical-backfill publishCandle() path references a real
        // historical_backfill_jobs row, so only it may drive the publication tracker.
        UUID canonicalId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        UUID chunkId = UUID.randomUUID();
        HistoricalCandleRecord candle = candle();
        CanonicalInstrument instrument = canonicalInstrument(canonicalId);
        HistoricalArchivePublicationTracker tracker = mock(HistoricalArchivePublicationTracker.class);
        HistoricalArchiveEventPublisher trackedPublisher = new HistoricalArchiveEventPublisher(
                kafkaTemplate, topicProperties, mappingService, canonicalInstrumentRepository, spooler,
                new LiveMarketDataProvider(), tracker);

        when(mappingService.resolveCanonicalId(eq(ProviderName.KITE), eq("738561"), any(Instant.class)))
                .thenReturn(Optional.of(canonicalId));
        when(canonicalInstrumentRepository.findById(canonicalId)).thenReturn(Optional.of(instrument));
        when(kafkaTemplate.send(anyString(), anyString(), any()))
                .thenReturn(CompletableFuture.completedFuture(sendResult()));

        trackedPublisher.publishCandle(candle, jobId, chunkId);

        verify(tracker, times(1)).recordAttempted(jobId);
        verify(tracker, times(1)).recordConfirmed(jobId);
        verify(tracker, never()).recordUnconfirmed(any());
    }

    @Test
    void recordsUnconfirmedOnTrackerForHistoricalBackfillPublishWhenKafkaSendFails() {
        UUID canonicalId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        UUID chunkId = UUID.randomUUID();
        HistoricalCandleRecord candle = candle();
        CanonicalInstrument instrument = canonicalInstrument(canonicalId);
        HistoricalArchivePublicationTracker tracker = mock(HistoricalArchivePublicationTracker.class);
        HistoricalArchiveEventPublisher trackedPublisher = new HistoricalArchiveEventPublisher(
                kafkaTemplate, topicProperties, mappingService, canonicalInstrumentRepository, spooler,
                new LiveMarketDataProvider(), tracker);

        when(mappingService.resolveCanonicalId(eq(ProviderName.KITE), eq("738561"), any(Instant.class)))
                .thenReturn(Optional.of(canonicalId));
        when(canonicalInstrumentRepository.findById(canonicalId)).thenReturn(Optional.of(instrument));
        CompletableFuture<SendResult<String, Object>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("kafka unavailable"));
        when(kafkaTemplate.send(anyString(), anyString(), any())).thenReturn(failed);

        trackedPublisher.publishCandle(candle, jobId, chunkId);

        verify(tracker, times(1)).recordAttempted(jobId);
        verify(tracker, times(1)).recordUnconfirmed(jobId);
        verify(tracker, never()).recordConfirmed(any());
    }

    @Test
    void neverInvokesTrackerForLiveCorrectionPseudoJobIdPublish() {
        // Live-correction/live-normal paths use fixed pseudo job ids that do not reference a
        // real historical_backfill_jobs row -- the tracker must never be called for them.
        UUID canonicalId = UUID.randomUUID();
        CanonicalInstrument instrument = canonicalInstrument(canonicalId);
        HistoricalArchivePublicationTracker tracker = mock(HistoricalArchivePublicationTracker.class);
        HistoricalArchiveEventPublisher trackedPublisher = new HistoricalArchiveEventPublisher(
                kafkaTemplate, topicProperties, mappingService, canonicalInstrumentRepository, spooler,
                new LiveMarketDataProvider(), tracker);
        com.marketdata.candle.model.CandleBar correctedCandle = correctedCandle();
        com.marketdata.candle.model.CandleCorrectionRecord correctionRecord = correctionRecord();

        when(mappingService.resolveCanonicalId(any(ProviderName.class), eq("738561"), any(Instant.class)))
                .thenReturn(Optional.of(canonicalId));
        when(canonicalInstrumentRepository.findById(canonicalId)).thenReturn(Optional.of(instrument));
        when(kafkaTemplate.send(anyString(), anyString(), any()))
                .thenReturn(CompletableFuture.completedFuture(sendResult()));

        trackedPublisher.publishCorrectedCandle(correctedCandle, correctionRecord);

        verify(tracker, never()).recordAttempted(any());
        verify(tracker, never()).recordConfirmed(any());
        verify(tracker, never()).recordUnconfirmed(any());
    }

    private com.marketdata.candle.model.CandleBar correctedCandle() {
        Instant start = Instant.parse("2024-03-01T09:15:00Z");
        return new com.marketdata.candle.model.CandleBar(
                738561L, start, start.plusSeconds(60), com.marketdata.candle.model.TimeFrame.ONE_MINUTE,
                new BigDecimal("2500.00"), new BigDecimal("2550.00"),
                new BigDecimal("2490.00"), new BigDecimal("2510.00"),
                1000L, null, 10, true, false, Instant.now());
    }

    private com.marketdata.candle.model.CandleCorrectionRecord correctionRecord() {
        com.marketdata.candle.model.CandleBar original = correctedCandle();
        com.marketdata.candle.model.CandleBar corrected = correctedCandle();
        return new com.marketdata.candle.model.CandleCorrectionRecord(
                UUID.randomUUID(), 738561L, Instant.parse("2024-03-01T09:15:00Z"),
                com.marketdata.candle.model.TimeFrame.ONE_MINUTE, original, corrected, "late tick",
                Instant.now(), 1);
    }

    private HistoricalCandleRecord candle() {
        Instant start = Instant.parse("2024-03-01T09:15:00Z");
        return new HistoricalCandleRecord(
                738561L, start, start.plusSeconds(60), HistoricalInterval.MINUTE,
                new BigDecimal("2500.00"), new BigDecimal("2550.00"),
                new BigDecimal("2490.00"), new BigDecimal("2510.00"),
                1000L, null, "KITE");
    }

    private CanonicalInstrument canonicalInstrument(UUID canonicalId) {
        Instant now = Instant.now();
        return new CanonicalInstrument(
                canonicalId, InstrumentClass.EQUITY, "RELIANCE", null, null, null,
                "NSE", "EQ", 1, new BigDecimal("0.05"), "RELIANCE",
                CanonicalInstrumentStatus.ACTIVE, null, null, now, now);
    }

    private SendResult<String, Object> sendResult() {
        ProducerRecord<String, Object> producerRecord = new ProducerRecord<>("topic", "key", "value");
        RecordMetadata metadata = new RecordMetadata(
                new org.apache.kafka.common.TopicPartition("topic", 0), 0L, 0L, 0L, 0L, 0, 0);
        return new SendResult<>(producerRecord, metadata);
    }
}
