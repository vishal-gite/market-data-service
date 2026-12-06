package com.marketdata.historical.derivation;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.CandleCorrectionRecord;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.historical.dataset.StaleCandlePartitionService;
import com.marketdata.publishing.model.EventMetadata;
import com.marketdata.publishing.model.EventType;
import com.marketdata.publishing.model.MarketEventEnvelope;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.Acknowledgment;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

class CandleCorrectionReconciliationConsumerTest {

    private final StaleCandlePartitionService staleCandlePartitionService = mock(StaleCandlePartitionService.class);
    private final CandleCorrectionReconciliationConsumer consumer =
            new CandleCorrectionReconciliationConsumer(staleCandlePartitionService);

    @Test
    void marksThePartitionStaleUsingTheBaseOneMinuteTimeframeAndAcknowledges() {
        UUID correctionId = UUID.randomUUID();
        Instant bucketStart = LocalDate.of(2024, 6, 10).atStartOfDay(ZoneOffset.UTC).plusHours(4).toInstant();
        CandleCorrectionRecord correction = new CandleCorrectionRecord(correctionId, 12345L, bucketStart,
                TimeFrame.ONE_MINUTE, candle(12345L), candle(12345L), "late-tick", Instant.now(), 2);
        MarketEventEnvelope<CandleCorrectionRecord> envelope = new MarketEventEnvelope<>(
                EventMetadata.create(EventType.CANDLE_CORRECTED, 12345L, "1234567890", "instance-1"), correction);
        ConsumerRecord<String, Object> record = new ConsumerRecord<>("marketdata.candles.corrected", 0, 7L,
                Instant.now().toEpochMilli(), TimestampType.CREATE_TIME, 0, 0, "12345", envelope, new RecordHeaders(), java.util.Optional.empty());
        Acknowledgment acknowledgment = mock(Acknowledgment.class);

        consumer.onCorrection(record, acknowledgment);

        verify(staleCandlePartitionService).markStale(eq(12345L), eq(LocalDate.of(2024, 6, 10)), eq("1m"),
                eq(correctionId.toString()));
        verify(acknowledgment).acknowledge();
    }

    @Test
    void acksAndSkipsAnUnexpectedPayloadShapeWithoutCallingTheService() {
        ConsumerRecord<String, Object> record = new ConsumerRecord<>("marketdata.candles.corrected", 0, 9L,
                Instant.now().toEpochMilli(), TimestampType.CREATE_TIME, 0, 0, "x", "not-an-envelope", new RecordHeaders(), java.util.Optional.empty());
        Acknowledgment acknowledgment = mock(Acknowledgment.class);

        consumer.onCorrection(record, acknowledgment);

        verifyNoInteractions(staleCandlePartitionService);
        verify(acknowledgment).acknowledge();
    }

    @Test
    void doesNotAcknowledgeAndRethrowsWhenMarkStaleFails() {
        UUID correctionId = UUID.randomUUID();
        CandleCorrectionRecord correction = new CandleCorrectionRecord(correctionId, 999L, Instant.now(),
                TimeFrame.ONE_MINUTE, candle(999L), candle(999L), "late-tick", Instant.now(), 1);
        MarketEventEnvelope<CandleCorrectionRecord> envelope = new MarketEventEnvelope<>(
                EventMetadata.create(EventType.CANDLE_CORRECTED, 999L, "1234567890", "instance-1"), correction);
        ConsumerRecord<String, Object> record = new ConsumerRecord<>("marketdata.candles.corrected", 0, 1L,
                Instant.now().toEpochMilli(), TimestampType.CREATE_TIME, 0, 0, "999", envelope, new RecordHeaders(), java.util.Optional.empty());
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        doThrow(new RuntimeException("db down")).when(staleCandlePartitionService)
                .markStale(anyLong(), any(), anyString(), anyString());

        assertThrows(RuntimeException.class, () -> consumer.onCorrection(record, acknowledgment));

        verify(acknowledgment, never()).acknowledge();
    }

    private static CandleBar candle(long instrumentToken) {
        Instant now = Instant.now();
        return new CandleBar(instrumentToken, now, now.plusSeconds(60), TimeFrame.ONE_MINUTE,
                new BigDecimal("100.0000"), new BigDecimal("101.0000"), new BigDecimal("99.0000"),
                new BigDecimal("100.5000"), 1000L, 10000L, 5, true, false, now);
    }
}
