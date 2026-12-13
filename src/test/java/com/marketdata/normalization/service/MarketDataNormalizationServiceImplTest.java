package com.marketdata.normalization.service;

import com.marketdata.candle.aggregator.CandleAggregator;
import com.marketdata.common.constants.ExchangeConstants;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.common.time.HighResolutionNanoClock;
import com.marketdata.ingestion.model.RawQuotePacket;
import com.marketdata.ingestion.model.RawTickType;
import com.marketdata.instrument.resolver.InstrumentResolver;
import com.marketdata.instrument.resolver.InMemoryInstrumentResolver;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.normalization.mapper.TickNormalizationMapper;
import com.marketdata.normalization.model.EnrichedNormalizedEvent;
import com.marketdata.normalization.model.NormalizationContext;
import com.marketdata.normalization.model.NormalizationResult;
import com.marketdata.normalization.model.PriceScaleSpec;
import com.marketdata.normalization.model.TimestampSource;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import com.marketdata.observability.tracing.NumericTraceIdAllocator;
import com.marketdata.publishing.service.MarketDataPublishingService;
import com.marketdata.quality.model.QualityCheckResult;
import com.marketdata.quality.validator.MarketDataQualityValidator;
import com.marketdata.subscription.strategy.DynamicAtmOptionStrategy;
import org.junit.jupiter.api.Test;
import org.springframework.context.ApplicationEventPublisher;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.Optional;
import java.util.List;
import java.util.UUID;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class MarketDataNormalizationServiceImplTest {

    @Test
    void masterSwapBetweenResolutionAndValidationFailsClosed() {
        InMemoryInstrumentResolver resolver = new InMemoryInstrumentResolver();
        long token = ExchangeConstants.TOKEN_NIFTY_50;
        Instrument old = new Instrument(token, UUID.randomUUID(), 1, "OLD", "OLD",
                BigDecimal.ZERO, new BigDecimal("0.05"), 1, InstrumentType.EQ, "NSE", "NSE", true);
        Instrument replacement = new Instrument(token, UUID.randomUUID(), 2, "NEW", "NEW",
                BigDecimal.ZERO, new BigDecimal("0.05"), 1, InstrumentType.EQ, "NSE", "NSE", true);
        resolver.reloadCache(List.of(old), List.of());
        TickNormalizationMapper mapper = mock(TickNormalizationMapper.class);
        MarketDataQualityValidator qualityValidator = mock(MarketDataQualityValidator.class);
        CandleAggregator candleAggregator = mock(CandleAggregator.class);
        MarketDataPublishingService publisher = mock(MarketDataPublishingService.class);
        MarketDataMetricsFacade metrics = mock(MarketDataMetricsFacade.class);
        HighResolutionNanoClock clock = mock(HighResolutionNanoClock.class);
        ApplicationEventPublisher events = mock(ApplicationEventPublisher.class);
        DynamicAtmOptionStrategy strategy = mock(DynamicAtmOptionStrategy.class);
        NumericTraceIdAllocator traceIds = mock(NumericTraceIdAllocator.class);
        when(traceIds.nextId()).thenReturn("1234567890");
        Instant ingress = Instant.parse("2026-11-08T10:00:00Z");
        RawQuotePacket raw = new RawQuotePacket(token, RawTickType.LTP, 12345L, 0, 0, 0, 0, 0,
                0, 0, 0, 0, 0, 0, 0, null, null, null, 0);
        NormalizedTick tick = NormalizedTick.withoutDepth(token, ingress, BigDecimal.TEN, null, null,
                null, null, null, null, null, TimestampSource.MISSING);
        EnrichedNormalizedEvent enriched = new EnrichedNormalizedEvent(tick, RawTickType.LTP,
                null, null, null, null, null, null, null,
                new NormalizationContext(token, old, PriceScaleSpec.STANDARD_PAISE, ingress, null,
                        TimestampSource.MISSING, 0));
        when(clock.instant()).thenReturn(ingress);
        when(mapper.mapToNormalizedEvent(raw, old, ingress)).thenAnswer(invocation -> {
            resolver.reloadCache(List.of(replacement), List.of());
            return enriched;
        });
        var violation = new com.marketdata.quality.model.QualityViolationRecord(
                com.marketdata.quality.model.QualityViolationType.INSTRUMENT_IDENTITY_UNAVAILABLE,
                com.marketdata.quality.model.ValidationSeverity.CRITICAL, "test", "stale", "", "");
        when(qualityValidator.validate(tick, "KITE_WEBSOCKET_BINARY", null))
                .thenReturn(QualityCheckResult.quarantine(List.of(violation)));
        MarketDataNormalizationServiceImpl service = new MarketDataNormalizationServiceImpl(
                resolver, mapper, qualityValidator, candleAggregator, publisher, metrics, clock, events, strategy,
                traceIds);

        assertFalse(service.normalizeAndRoute(raw).isSuccess());
        verify(qualityValidator).validate(tick, "KITE_WEBSOCKET_BINARY", null);
        verifyNoInteractions(candleAggregator, publisher, events, strategy);
    }

    @Test
    void routesValidNormalizedTickToCandleKafkaAndPersistenceEvents() {
        InstrumentResolver resolver = mock(InstrumentResolver.class);
        TickNormalizationMapper mapper = mock(TickNormalizationMapper.class);
        MarketDataQualityValidator qualityValidator = mock(MarketDataQualityValidator.class);
        CandleAggregator candleAggregator = mock(CandleAggregator.class);
        MarketDataPublishingService publishingService = mock(MarketDataPublishingService.class);
        MarketDataMetricsFacade metrics = mock(MarketDataMetricsFacade.class);
        HighResolutionNanoClock clock = mock(HighResolutionNanoClock.class);
        ApplicationEventPublisher eventPublisher = mock(ApplicationEventPublisher.class);
        DynamicAtmOptionStrategy atmOptionStrategy = mock(DynamicAtmOptionStrategy.class);
        NumericTraceIdAllocator traceIds = mock(NumericTraceIdAllocator.class);
        when(traceIds.nextId()).thenReturn("1234567890", "1234567891");
        Instant ingress = Instant.parse("2026-11-08T10:00:00Z");
        long ingressNanos = System.nanoTime();
        Instrument instrument = new Instrument(ExchangeConstants.TOKEN_NIFTY_50, UUID.randomUUID(),
                1, "NIFTY 50", "NIFTY", BigDecimal.ZERO, new BigDecimal("0.05"), 0,
                InstrumentType.INDEX, "INDICES", "NSE", true);
        RawQuotePacket raw = new RawQuotePacket(
                ExchangeConstants.TOKEN_NIFTY_50, RawTickType.LTP, 12345L, 0, 0, 0, 0, 0,
                0, 0, 0, 0, 0, 0, 0, null, null, null, ingressNanos
        );
        NormalizedTick tick = NormalizedTick.withoutDepth(
                ExchangeConstants.TOKEN_NIFTY_50, ingress, new BigDecimal("123.45"), null, null, null,
                null, null, null, null, TimestampSource.MISSING
        );
        EnrichedNormalizedEvent enriched = new EnrichedNormalizedEvent(
                tick,
                RawTickType.LTP,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                new NormalizationContext(
                        ExchangeConstants.TOKEN_NIFTY_50, instrument, PriceScaleSpec.STANDARD_PAISE, ingress, null,
                        TimestampSource.MISSING, ingressNanos
                )
        );
        when(resolver.resolveByToken(ExchangeConstants.TOKEN_NIFTY_50)).thenReturn(Optional.of(instrument));
        when(resolver.withCurrentInstrument(eq(ExchangeConstants.TOKEN_NIFTY_50), any()))
                .thenAnswer(invocation -> {
                    Function<Optional<com.marketdata.instrument.model.Instrument>, QualityCheckResult> action =
                            invocation.getArgument(1);
                    return action.apply(Optional.of(instrument));
                });
        when(clock.instant()).thenReturn(ingress);
        when(mapper.mapToNormalizedEvent(eq(raw), eq(instrument), eq(ingress))).thenReturn(enriched);
        when(qualityValidator.validate(eq(tick), anyString(), eq(instrument))).thenReturn(QualityCheckResult.valid());
        when(publishingService.publishNormalizedTick(eq(tick), anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));

        MarketDataNormalizationServiceImpl service = new MarketDataNormalizationServiceImpl(
                resolver, mapper, qualityValidator, candleAggregator, publishingService,
                metrics, clock, eventPublisher, atmOptionStrategy, traceIds
        );

        NormalizationResult result = service.normalizeAndRoute(raw);

        assertTrue(result.isSuccess());
        var ordered = inOrder(qualityValidator, atmOptionStrategy, candleAggregator, publishingService, eventPublisher);
        ordered.verify(qualityValidator).validate(tick, "KITE_WEBSOCKET_BINARY", instrument);
        ordered.verify(atmOptionStrategy).updateSpotPriceFromTick(tick, instrument);
        ordered.verify(candleAggregator).processTick(tick);
        ordered.verify(publishingService).publishNormalizedTick(tick, "1234567890");
        ordered.verify(eventPublisher).publishEvent(enriched);
        verify(publishingService).publishNormalizedTick(tick, "1234567890");

        when(publishingService.publishNormalizedTick(eq(tick), anyString()))
                .thenThrow(new IllegalStateException("synchronous Kafka setup failure"));
        assertThrows(IllegalStateException.class, () -> service.normalizeAndRoute(raw));
        ordered.verify(qualityValidator).validate(tick, "KITE_WEBSOCKET_BINARY", instrument);
        ordered.verify(atmOptionStrategy).updateSpotPriceFromTick(tick, instrument);
        ordered.verify(candleAggregator).processTick(tick);
        ordered.verify(publishingService).publishNormalizedTick(tick, "1234567891");

        verify(eventPublisher).publishEvent(enriched);
    }
}
