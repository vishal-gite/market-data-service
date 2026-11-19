package com.marketdata.publishing.service;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.candle.repository.CandleRepository;
import com.marketdata.instrument.canonical.CanonicalInstrumentIdResolver;
import com.marketdata.publishing.kafka.KafkaDurableEventPublisher;
import com.marketdata.publishing.kafka.KafkaTickEventPublisher;
import com.marketdata.publishing.model.MarketEventEnvelope;
import com.marketdata.publishing.schema.MarketEventSchemaRegistry;
import com.marketdata.observability.tracing.NumericTraceIdAllocator;
import org.slf4j.MDC;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.verify;
import org.mockito.ArgumentCaptor;
import java.util.concurrent.CompletableFuture;

class MarketDataPublishingServiceImplTest {

    @Test
    void continuesActiveTraceForFinalizedCandleWhenNoExplicitTraceIsProvided() {
        KafkaDurableEventPublisher durablePublisher = mock(KafkaDurableEventPublisher.class);
        MarketDataPublishingServiceImpl service = new MarketDataPublishingServiceImpl(
                mock(KafkaTickEventPublisher.class),
                durablePublisher,
                mock(MarketEventSchemaRegistry.class),
                mock(CandleRepository.class),
                mock(CanonicalInstrumentIdResolver.class),
                "test",
                mock(NumericTraceIdAllocator.class)
        );
        when(durablePublisher.publish(any())).thenReturn(CompletableFuture.completedFuture(null));
        Instant start = Instant.parse("2026-11-12T04:00:00Z");
        CandleBar candle = new CandleBar(12345L, start, start.plusSeconds(60), TimeFrame.ONE_MINUTE,
                BigDecimal.TEN, BigDecimal.TEN, BigDecimal.TEN, BigDecimal.TEN,
                1L, null, 1, true, false, start.plusSeconds(60));

        try {
            MDC.put("traceId", "1234567890");
            service.publishFinalizedCandle(candle, null);

            ArgumentCaptor<MarketEventEnvelope<CandleBar>> envelope =
                    ArgumentCaptor.forClass(MarketEventEnvelope.class);
            verify(durablePublisher).publish(envelope.capture());
            org.junit.jupiter.api.Assertions.assertEquals("1234567890", envelope.getValue().metadata().traceId());
        } finally {
            MDC.clear();
        }
    }

    @Test
    void retainsSyntheticCandleForLocalUseButNeverPublishesItAsFinalized() {
        KafkaDurableEventPublisher durablePublisher = mock(KafkaDurableEventPublisher.class);
        MarketEventSchemaRegistry schemaRegistry = mock(MarketEventSchemaRegistry.class);
        CandleRepository candleRepository = mock(CandleRepository.class);
        MarketDataPublishingServiceImpl service = new MarketDataPublishingServiceImpl(
                mock(KafkaTickEventPublisher.class),
                durablePublisher,
                schemaRegistry,
                candleRepository,
                mock(CanonicalInstrumentIdResolver.class),
                "test",
                mock(NumericTraceIdAllocator.class)
        );
        Instant start = Instant.parse("2026-11-12T04:00:00Z");
        CandleBar synthetic = CandleBar.createSyntheticGap(
                12345L, start, start.plusSeconds(60), TimeFrame.ONE_MINUTE,
                new BigDecimal("100"), null
        );

        service.onCandleClosedEvent(synthetic);

        verify(candleRepository).upsertBatch(java.util.List.of(synthetic));
        verifyNoInteractions(durablePublisher, schemaRegistry);
        assertThrows(IllegalArgumentException.class,
                () -> service.publishFinalizedCandle(synthetic, "synthetic-test"));
        verify(durablePublisher, never()).publish(any());
    }
}
