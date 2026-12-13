package com.marketdata.subscription.selection;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.resolver.InstrumentResolver;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.normalization.model.EnrichedNormalizedEvent;
import java.util.HashMap;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.MathContext;
import java.time.Instant;
import java.time.Duration;
import java.util.Locale;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicReference;

@Component
public class MarketContextProvider {

    private static final BigDecimal MINUTES_PER_TRADING_YEAR = BigDecimal.valueOf(252L * 390L);
    private final InstrumentResolver resolver;
    private final SelectionProperties properties;
    private record Sample(BigDecimal value, Instant observedAt) {
        Sample latest(Sample candidate) {
            return candidate.observedAt.isBefore(observedAt) ? this : candidate;
        }
    }

    private final ConcurrentMap<String, Sample> spotPrices = new ConcurrentHashMap<>();
    private final AtomicReference<Sample> indiaVix = new AtomicReference<>();
    private final AtomicReference<Instant> lastObservedAt = new AtomicReference<>();
    private volatile MarketRegime stableRegime = MarketRegime.UNAVAILABLE_OR_UNKNOWN;

    public MarketContextProvider(InstrumentResolver resolver, SelectionProperties properties) {
        this.resolver = resolver;
        this.properties = properties;
    }

    @EventListener
    public void onNormalizedMarketEvent(EnrichedNormalizedEvent event) {
        update(event.tick(), event.context().instrument());
    }

    public void onTick(NormalizedTick tick) {
        update(tick, resolver.resolveByToken(tick.instrumentToken()).orElse(null));
    }

    private void update(NormalizedTick tick, Instrument instrument) {
        if (instrument == null || tick.lastPrice() == null) return;
        String symbol = instrument.tradingSymbol().toUpperCase(Locale.ROOT);
        Instant observedAt = tick.systemIngressTimestamp();
        if (observedAt == null) return;
        if (instrument.instrumentType() == InstrumentType.INDEX && "NSE".equalsIgnoreCase(instrument.exchange())) {
            Sample candidate = new Sample(tick.lastPrice(), observedAt);
            properties.getUniverse().getSpotSymbols().forEach((underlying, spotSymbol) -> {
                if (symbol.equalsIgnoreCase(spotSymbol)) spotPrices.merge(underlying, candidate, Sample::latest);
            });
            if (symbol.equals("INDIA VIX")) {
                indiaVix.accumulateAndGet(candidate, (previous, next) -> previous == null ? next : previous.latest(next));
            }
        }
        lastObservedAt.accumulateAndGet(observedAt, (previous, next) ->
                previous != null && next.isBefore(previous) ? previous : next);
    }

    public MarketContext snapshot() {
        Instant now = Instant.now();
        Duration maxAge = properties.getRegime().getMaxContextAge();
        Sample index = indiaVix.get();
        BigDecimal vix = index != null && isFresh(index.observedAt(), now, maxAge) ? index.value() : null;
        var freshSpots = new HashMap<String, BigDecimal>();
        var expectedMoves = new HashMap<String, BigDecimal>();
        spotPrices.forEach((underlying, sample) -> {
            if (isFresh(sample.observedAt(), now, maxAge)) {
                freshSpots.put(underlying, sample.value());
                BigDecimal move = expectedMove(sample.value(), vix);
                if (move != null) expectedMoves.put(underlying, move);
            }
        });
        MarketRegime regime = updateRegime(vix);
        return new MarketContext(
                regime,
                freshSpots.get("NIFTY"),
                freshSpots.get("BANKNIFTY"),
                vix,
                expectedMoves.get("NIFTY"),
                expectedMoves.get("BANKNIFTY"),
                lastObservedAt.get(),
                vix == null ? "UNAVAILABLE" : "INDIA_VIX_ANNUALIZED_PROXY",
                freshSpots,
                expectedMoves
        );
    }

    private BigDecimal expectedMove(BigDecimal spot, BigDecimal vix) {
        if (spot == null || vix == null || vix.signum() <= 0) return null;
        double minutes = properties.getStrike().getExpectedMoveHorizonMinutes();
        double fraction = (vix.doubleValue() / 100.0)
                * Math.sqrt(minutes / MINUTES_PER_TRADING_YEAR.doubleValue())
                * properties.getStrike().getExpectedMoveMultiplier();
        if (!Double.isFinite(fraction) || fraction <= 0.0) return null;
        return spot.multiply(BigDecimal.valueOf(fraction), MathContext.DECIMAL64);
    }

    private boolean isFresh(Instant observedAt, Instant now, Duration maxAge) {
        if (observedAt == null || maxAge == null) return false;
        Duration age = Duration.between(observedAt, now);
        return !age.isNegative() && age.compareTo(maxAge) <= 0;
    }

    private MarketRegime updateRegime(BigDecimal vix) {
        if (vix == null || vix.signum() <= 0) return MarketRegime.UNAVAILABLE_OR_UNKNOWN;
        double value = vix.doubleValue();
        SelectionProperties.Regime regimeProperties = properties.getRegime();
        MarketRegime previous = stableRegime;
        if (previous == MarketRegime.HIGH_VOLATILITY
                && value >= regimeProperties.getHighVixLower() - regimeProperties.getHysteresis()) {
            return stableRegime = MarketRegime.HIGH_VOLATILITY;
        }
        if (previous == MarketRegime.LOW_VOLATILITY
                && value <= regimeProperties.getLowVixUpper() + regimeProperties.getHysteresis()) {
            return stableRegime = MarketRegime.LOW_VOLATILITY;
        }
        if (value >= regimeProperties.getHighVixLower()) {
            return stableRegime = MarketRegime.HIGH_VOLATILITY;
        }
        if (value <= regimeProperties.getLowVixUpper()) {
            return stableRegime = MarketRegime.LOW_VOLATILITY;
        }
        return stableRegime = MarketRegime.NORMAL_VOLATILITY;
    }
}
