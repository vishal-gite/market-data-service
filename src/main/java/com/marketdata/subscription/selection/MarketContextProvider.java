package com.marketdata.subscription.selection;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.resolver.InstrumentResolver;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.MathContext;
import java.time.Instant;
import java.time.Duration;
import java.util.Locale;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

@Component
public class MarketContextProvider {

    private static final BigDecimal MINUTES_PER_TRADING_YEAR = BigDecimal.valueOf(252L * 390L);
    private final InstrumentResolver resolver;
    private final SelectionProperties properties;
    private final ConcurrentMap<String, BigDecimal> spotPrices = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, Instant> spotObservedAt = new ConcurrentHashMap<>();
    private volatile BigDecimal indiaVix;
    private volatile Instant vixObservedAt;
    private volatile Instant lastObservedAt;
    private volatile MarketRegime stableRegime = MarketRegime.UNAVAILABLE_OR_UNKNOWN;

    public MarketContextProvider(InstrumentResolver resolver, SelectionProperties properties) {
        this.resolver = resolver;
        this.properties = properties;
    }

    @EventListener
    public void onTick(NormalizedTick tick) {
        Instrument instrument = resolver.resolveByToken(tick.instrumentToken()).orElse(null);
        if (instrument == null || tick.lastPrice() == null) return;
        String symbol = instrument.tradingSymbol().toUpperCase(Locale.ROOT);
        if (symbol.equals("NIFTY 50")) {
            spotPrices.put("NIFTY", tick.lastPrice());
            spotObservedAt.put("NIFTY", tick.systemIngressTimestamp());
        }
        if (symbol.equals("NIFTY BANK")) {
            spotPrices.put("BANKNIFTY", tick.lastPrice());
            spotObservedAt.put("BANKNIFTY", tick.systemIngressTimestamp());
        }
        if (symbol.equals("INDIA VIX")) {
            indiaVix = tick.lastPrice();
            vixObservedAt = tick.systemIngressTimestamp();
        }
        lastObservedAt = tick.systemIngressTimestamp();
    }

    public MarketContext snapshot() {
        Instant now = Instant.now();
        Duration maxAge = properties.getRegime().getMaxContextAge();
        BigDecimal vix = isFresh(vixObservedAt, now, maxAge) ? indiaVix : null;
        BigDecimal nifty = isFresh(spotObservedAt.get("NIFTY"), now, maxAge) ? spotPrices.get("NIFTY") : null;
        BigDecimal bankNifty = isFresh(spotObservedAt.get("BANKNIFTY"), now, maxAge)
                ? spotPrices.get("BANKNIFTY") : null;
        MarketRegime regime = updateRegime(vix);
        return new MarketContext(
                regime,
                nifty,
                bankNifty,
                vix,
                expectedMove(nifty, vix),
                expectedMove(bankNifty, vix),
                lastObservedAt,
                vix == null ? "UNAVAILABLE" : "INDIA_VIX_ANNUALIZED_PROXY"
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
