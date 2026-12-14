package com.marketdata.subscription.selection;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.instrument.model.OptionType;
import com.marketdata.instrument.resolver.InstrumentResolver;
import com.marketdata.subscription.model.SubscriptionTarget;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class RestrictedLiveUniverseTest {
    private static final Instant CLOSE = Instant.parse("2027-01-05T10:00:00Z");
    private static final Instant NEXT_CLOSE = CLOSE.plusSeconds(7 * 86400);
    private static final Instant BEFORE = CLOSE.minusNanos(1);
    private static final BigDecimal TICK = new BigDecimal("0.05");
    private static final UUID VERSION = new UUID(7, 1);
    @TempDir Path folder;

    @Test
    void selectionMovesAtmAndRollsAtPinnedExpiryWithoutAdmittingUnpinnedStrikes() throws Exception {
        var properties = configuration();
        var mappings = mock(CanonicalInstrumentMappingService.class);
        var file = manifest();
        var guard = new RestrictedLiveUniverse(properties, mapper(), mappings, file.toString());
        var selector = mock(InstrumentResolver.class);
        var context = mock(MarketContextProvider.class);
        var date = LocalDate.of(2027, 1, 5);
        when(selector.resolveBySymbol("NIFTY 50")).thenReturn(Optional.of(spot(1, "NIFTY 50")));
        when(selector.resolveBySymbol("INDIA VIX")).thenReturn(Optional.of(spot(2, "INDIA VIX")));
        when(selector.getActiveMasterVersion()).thenReturn(VERSION);
        when(selector.getAvailableExpiries("NIFTY")).thenReturn(List.of(date, date.plusDays(7)));
        when(selector.getActiveOptionChain("NIFTY", date)).thenReturn(List.of(
                derivative(101, date, 100), derivative(102, date, 110), derivative(199, date, 120)));
        when(selector.getActiveOptionChain("NIFTY", date.plusDays(7))).thenReturn(List.of(derivative(103, date.plusDays(7), 110)));
        when(selector.getActiveFutures("NIFTY")).thenReturn(List.of(derivative(104, date.plusDays(7), null)));
        for (Instant at : List.of(BEFORE, CLOSE)) {
            for (long token : List.of(1L, 2L, 101L, 102L, 103L, 104L, 199L)) {
                when(mappings.resolveCanonicalId(ProviderName.KITE, Long.toString(token), at)).thenReturn(Optional.of(id(token)));
            }
        }
        var before = engine(properties, guard, selector, context, BEFORE);
        when(context.snapshot()).thenReturn(context(100));
        assertThat(tokens(before.evaluate())).containsExactlyInAnyOrder(1L, 2L, 101L, 104L);
        when(context.snapshot()).thenReturn(context(110));
        assertThat(tokens(before.evaluate())).containsExactlyInAnyOrder(1L, 2L, 102L, 104L);
        when(context.snapshot()).thenReturn(context(120));
        assertThat(tokens(before.evaluate())).containsExactlyInAnyOrder(1L, 2L, 104L);
        var atClose = engine(properties, guard, selector, context, CLOSE);
        when(context.snapshot()).thenReturn(context(110));
        assertThat(tokens(atClose.evaluate())).containsExactlyInAnyOrder(1L, 2L, 103L, 104L);

        when(mappings.resolveCanonicalId(ProviderName.KITE, "103", CLOSE)).thenReturn(Optional.of(id(9_999)));
        assertThat(tokens(atClose.evaluate())).containsExactlyInAnyOrder(1L, 2L, 104L);
    }

    @Test
    void manifestPinRejectsGatewayProfileMismatch() throws Exception {
        var config = configuration();
        var file = manifest();
        var guard = new RestrictedLiveUniverse(config, mapper(), mock(CanonicalInstrumentMappingService.class), file.toString());
        assertThat(guard.manifestSha256()).matches("[a-f0-9]{64}");
        Files.writeString(file, "\n", java.nio.file.StandardOpenOption.APPEND);
        assertThat(new RestrictedLiveUniverse(config, mapper(), mock(CanonicalInstrumentMappingService.class), file.toString())
                .manifestSha256()).isNotEqualTo(guard.manifestSha256());
        config.getUniverse().setUnderlyings(List.of("NIFTY", "BANKNIFTY"));
        assertThatThrownBy(() -> new RestrictedLiveUniverse(config, mapper(),
                mock(CanonicalInstrumentMappingService.class), file.toString()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("differs");
    }

    private AdaptiveSubscriptionSelectionEngine engine(SelectionProperties properties, RestrictedLiveUniverse guard,
            InstrumentResolver resolver, MarketContextProvider context, Instant at) {
        var discovery = new InstrumentUniverseDiscovery(resolver);
        var observations = mock(MarketObservationProvider.class);
        var application = mock(ApplicationProperties.class, RETURNS_DEEP_STUBS);
        when(application.provider().kite().maxTokensPerConnection()).thenReturn(100);
        when(application.provider().kite().maxWebsocketConnections()).thenReturn(1);
        return new AdaptiveSubscriptionSelectionEngine(resolver, discovery, new CandidateInstrumentProvider(discovery), context,
                new ExpirySelectionPolicy(properties), new DynamicStrikeRangeCalculator(properties),
                new CoverageConstraintEvaluator(properties), new SubscriptionTierAssignmentEngine(properties),
                new LiquidityRankingEngine(observations, new InstrumentDataQualityEvaluator(), properties),
                new SubscriptionBudgetManager(properties, application, new SubscriptionPriorityManager()),
                observations, properties, Clock.fixed(at, ZoneOffset.UTC), guard);
    }

    private static SelectionProperties configuration() {
        var properties = new SelectionProperties();
        properties.setMode(SelectionMode.ADAPTIVE);
        properties.getUniverse().setRestrictLive(true);
        properties.getUniverse().setUnderlyings(List.of("NIFTY"));
        properties.getUniverse().setBenchmarkSymbols(List.of("NIFTY 50", "INDIA VIX"));
        properties.getExpiry().setIncludeNext(false);
        properties.getExpiry().setIncludeMonthly(false);
        properties.getStrike().setPolicy(StrikePolicy.FIXED_WINGS);
        properties.getStrike().setBaselineWings(0);
        return properties;
    }

    private Path manifest() throws Exception {
        var root = mapper().createObjectNode();
        var scope = root.putObject("liveScope");
        scope.put("futures", true);
        scope.putObject("underlyings").put("NIFTY 50", id(1).toString());
        scope.putObject("context").put("INDIA VIX", id(2).toString());
        var entries = root.putObject("references").putArray("entries");
        put(entries, 1, 1, "NIFTY 50", "SPOT", null, null);
        put(entries, 2, 2, "INDIA VIX", "SPOT", null, null);
        put(entries, 101, 1, "N-101", "OPTION", CLOSE, 100);
        put(entries, 102, 1, "N-102", "OPTION", CLOSE, 110);
        put(entries, 103, 1, "N-103", "OPTION", NEXT_CLOSE, 110);
        put(entries, 104, 1, "N-104", "FUTURE", NEXT_CLOSE, null);
        var file = folder.resolve("manifest.json");
        mapper().writeValue(file.toFile(), root);
        return file;
    }

    private void put(ArrayNode entries, long token, long parent, String symbol, String product, Instant expiry, Integer strike) {
        var entry = entries.addObject().put("effectiveFrom", "2027-01-01T00:00:00Z").put("knownAt", "2027-01-01T01:00:00Z");
        var binding = entry.putObject("binding").put("canonicalId", id(token).toString())
                .put("underlyingId", id(parent).toString()).put("provider", "kite").put("providerToken", token)
                .put("symbol", symbol).put("product", product);
        if (expiry != null) {
            entry.put("expiresAt", expiry.toString());
            binding.put("expiry", expiry.atOffset(ZoneOffset.UTC).toLocalDate().toString());
        }
        if (strike != null) binding.put("strike", strike).put("side", "CE");
    }

    private static MarketContext context(int spot) {
        return new MarketContext(MarketRegime.NORMAL_VOLATILITY, BigDecimal.valueOf(spot), null,
                BigDecimal.valueOf(15), null, null, BEFORE, "fixture");
    }

    private static Instrument spot(long token, String name) {
        return new Instrument(token, VERSION, token, name, name, BigDecimal.ONE, TICK, 0,
                InstrumentType.INDEX, "INDICES", "NSE", true);
    }

    private static DerivativeContract derivative(long token, LocalDate date, Integer strike) {
        return new DerivativeContract(token, VERSION, "NIFTY", date, strike == null ? null : BigDecimal.valueOf(strike),
                strike == null ? null : OptionType.CE, 50, TICK, strike == null ? "FUTURES" : "OPTIONS",
                "N-" + token, "NFO");
    }

    private static List<Long> tokens(SelectionRunResult run) {
        return run.targets().stream().map(SubscriptionTarget::instrumentToken).toList();
    }

    private static UUID id(long token) { return new UUID(19, token); }
    private static ObjectMapper mapper() { return new ObjectMapper().findAndRegisterModules(); }
}
