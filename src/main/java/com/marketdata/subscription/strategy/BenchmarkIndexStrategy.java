package com.marketdata.subscription.strategy;

import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.instrument.resolver.InstrumentResolver;
import com.marketdata.subscription.model.SubscriptionMode;
import com.marketdata.subscription.model.SubscriptionPriority;
import com.marketdata.subscription.model.SubscriptionTarget;
import com.marketdata.subscription.selection.SelectionProperties;
import com.marketdata.subscription.selection.SubscriptionTier;
import org.springframework.stereotype.Component;

import java.util.LinkedHashSet;
import java.util.Set;

@Component
public class BenchmarkIndexStrategy implements SubscriptionStrategy {

    private final InstrumentResolver instrumentResolver;
    private final SelectionProperties properties;

    public BenchmarkIndexStrategy(InstrumentResolver instrumentResolver, SelectionProperties properties) {
        this.instrumentResolver = instrumentResolver;
        this.properties = properties;
    }

    @Override
    public String getStrategyName() {
        return "BENCHMARK_INDEX_STRATEGY";
    }

    @Override
    public boolean isEnabled() {
        return true;
    }

    @Override
    public Set<SubscriptionTarget> resolveTargets() {
        Set<SubscriptionTarget> targets = new LinkedHashSet<>();
        Set<String> symbols = new LinkedHashSet<>(properties.getUniverse().getBenchmarkSymbols());
        if (properties.getUniverse().isIncludeNiftyFinService()) {
            symbols.add("NIFTY FIN SERVICE");
        }

        for (String symbol : symbols) {
            Instrument instrument = instrumentResolver.resolveBySymbol(symbol)
                    .filter(candidate -> "NSE".equalsIgnoreCase(candidate.exchange()))
                    .filter(candidate -> candidate.instrumentType() == InstrumentType.INDEX)
                    .orElse(null);
            if (instrument != null) {
                targets.add(SubscriptionTarget.fromInstrument(
                        instrument,
                        SubscriptionMode.FULL,
                        SubscriptionPriority.CRITICAL_SPOT,
                        getStrategyName(),
                        SubscriptionTier.T0_CORE
                ));
            }
        }
        return targets;
    }
}
