package com.marketdata.subscription.selection;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.subscription.model.SubscriptionTarget;
import com.marketdata.subscription.strategy.BenchmarkIndexStrategy;
import com.marketdata.ingestion.model.RawTickType;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.instrument.resolver.InstrumentResolver;
import com.marketdata.normalization.model.EnrichedNormalizedEvent;
import com.marketdata.normalization.model.NormalizationContext;
import com.marketdata.normalization.model.PriceScaleSpec;
import com.marketdata.normalization.model.TimestampSource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.io.ClassPathResource;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class MarketContextProviderTest {

    @Test
    void bundledYamlBindsExistingCoverageAndRoleUnderTheDocumentedPrefix() throws Exception {
        var yaml = new YamlPropertySourceLoader().load("application", new ClassPathResource("application.yml")).getFirst();
        var sources = org.springframework.boot.context.properties.source.ConfigurationPropertySources.from(yaml);
        var selection = new Binder(sources).bind("marketdata.subscription.selection",
                Bindable.of(SelectionProperties.class)).get();
        assertThat(selection.getMode()).isEqualTo(SelectionMode.LEGACY);
        assertThat(selection.getUniverse().getUnderlyings()).containsExactly("NIFTY", "BANKNIFTY");
        assertThat(selection.getUniverse().spotSymbol("BANKNIFTY")).isEqualTo("NIFTY BANK");
        assertThat(selection.getUniverse().effectiveBenchmarkSymbols())
                .containsExactly("NIFTY 50", "NIFTY BANK", "INDIA VIX");
    }

    @Test
    void configuredSpotFromEnrichedEventUsesLatestSampleAndSharesVixContext() {
        var overrides = new MapConfigurationPropertySource(Map.of(
                "marketdata.subscription.selection.universe.underlyings[0]", "CUSTOM",
                "marketdata.subscription.selection.universe.spot-symbols.custom", "CUSTOM INDEX"));
        var props = new Binder(overrides).bind("marketdata.subscription.selection",
                Bindable.of(SelectionProperties.class)).get();
        assertThat(props.isPolicyConfigurationValid()).isTrue();
        var provider = new MarketContextProvider(mock(InstrumentResolver.class), props);
        var now = Instant.now();
        provider.onNormalizedMarketEvent(event(12, "CUSTOM INDEX", "123.45", now));
        provider.onNormalizedMarketEvent(event(12, "CUSTOM INDEX", "122", now.minusSeconds(1)));
        provider.onNormalizedMarketEvent(event(13, "INDIA VIX", "17", now));

        var snapshot = provider.snapshot();
        assertThat(props.getUniverse().getUnderlyings()).isEqualTo(List.of("CUSTOM"));
        assertThat(snapshot.spotFor("CUSTOM")).isEqualByComparingTo("123.45");
        assertThat(snapshot.expectedMoveFor("CUSTOM")).isPositive();
        assertThat(snapshot.indiaVix()).isEqualByComparingTo("17");
        assertThat(snapshot.observedAt()).isEqualTo(now);
    }

    @Test
    void bothSelectorsEnrollMappedSpotWithoutDuplicatingTheBenchmarkConfiguration() {
        var props = new SelectionProperties();
        props.getUniverse().setUnderlyings(List.of("CUSTOM"));
        props.getUniverse().setSpotSymbols(Map.of("CUSTOM", "CUSTOM INDEX"));
        props.getUniverse().setBenchmarkSymbols(List.of("INDIA VIX"));
        var resolver = mock(InstrumentResolver.class);
        var now = Instant.now();
        var spot = event(12, "CUSTOM INDEX", "123.45", now).context().instrument();
        var vix = event(13, "INDIA VIX", "17", now).context().instrument();
        when(resolver.resolveBySymbol(spot.tradingSymbol())).thenReturn(Optional.of(spot));
        when(resolver.resolveBySymbol(vix.tradingSymbol())).thenReturn(Optional.of(vix));

        var legacy = new BenchmarkIndexStrategy(resolver, props);
        assertThat(legacy.resolveTargets()).extracting(SubscriptionTarget::tradingSymbol)
                .containsExactlyInAnyOrder("CUSTOM INDEX", "INDIA VIX");

        var application = mock(ApplicationProperties.class, RETURNS_DEEP_STUBS);
        when(application.provider().kite().maxTokensPerConnection()).thenReturn(150);
        when(application.provider().kite().maxWebsocketConnections()).thenReturn(1);
        props.setMode(SelectionMode.ADAPTIVE);
        var discovery = new InstrumentUniverseDiscovery(resolver);
        MarketObservationProvider observations = ignored -> Optional.empty();
        var adaptive = new AdaptiveSubscriptionSelectionEngine(resolver, discovery,
                new CandidateInstrumentProvider(discovery), new MarketContextProvider(resolver, props),
                new ExpirySelectionPolicy(props), new DynamicStrikeRangeCalculator(props),
                new CoverageConstraintEvaluator(props), new SubscriptionTierAssignmentEngine(props),
                new LiquidityRankingEngine(observations, new InstrumentDataQualityEvaluator(), props),
                new SubscriptionBudgetManager(props, application, new SubscriptionPriorityManager()),
                observations, props, java.time.Clock.system(com.marketdata.common.constants.MarketTimeConstants.IST_ZONE_ID));

        assertThat(adaptive.evaluate().targets()).extracting(SubscriptionTarget::tradingSymbol)
                .containsExactlyInAnyOrder("CUSTOM INDEX", "INDIA VIX");
    }

    private static EnrichedNormalizedEvent event(long token, String name, String price, Instant knownAt) {
        var instrument = new Instrument(token, UUID.randomUUID(), token, name, name,
                BigDecimal.ZERO, new BigDecimal("0.05"), 0, InstrumentType.INDEX, "INDICES", "NSE", true);
        var tick = NormalizedTick.withoutDepth(token, knownAt, new BigDecimal(price), null, null, null,
                null, null, null, null, TimestampSource.INGRESS_FALLBACK);
        var context = new NormalizationContext(token, instrument, PriceScaleSpec.STANDARD_PAISE,
                knownAt, null, TimestampSource.INGRESS_FALLBACK, 0);
        return new EnrichedNormalizedEvent(tick, RawTickType.INDEX_QUOTE, null, null, null,
                null, null, null, null, context);
    }
}
