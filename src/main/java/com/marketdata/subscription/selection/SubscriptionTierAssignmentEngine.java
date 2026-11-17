package com.marketdata.subscription.selection;

import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.subscription.model.SubscriptionMode;
import com.marketdata.subscription.model.SubscriptionPriority;
import com.marketdata.subscription.model.SubscriptionTarget;
import org.springframework.stereotype.Component;

@Component
public class SubscriptionTierAssignmentEngine {

    private final SelectionProperties properties;

    public SubscriptionTierAssignmentEngine(SelectionProperties properties) {
        this.properties = properties;
    }

    public SubscriptionTarget option(DerivativeContract contract, boolean coreCoverage, String source) {
        SubscriptionTier tier = coreCoverage ? SubscriptionTier.T1_CORE_OPTIONS : SubscriptionTier.T2_EXTENDED;
        SubscriptionMode mode = coreCoverage
                ? properties.getModes().getCoreOptions()
                : properties.getModes().getExtended();
        SubscriptionPriority priority = coreCoverage
                ? SubscriptionPriority.CORE_OPTION_COVERAGE
                : SubscriptionPriority.EXTENDED_COVERAGE;
        return SubscriptionTarget.fromDerivative(contract, mode, priority, source, tier);
    }

    public SubscriptionTarget benchmark(SubscriptionTarget benchmark) {
        return copy(benchmark, properties.getModes().getCore(), SubscriptionPriority.CRITICAL_SPOT,
                SubscriptionTier.T0_CORE, "ADAPTIVE_CORE_BENCHMARK");
    }

    public SubscriptionTarget future(DerivativeContract contract, String source) {
        return SubscriptionTarget.fromDerivative(
                contract, properties.getModes().getFutures(), SubscriptionPriority.ACTIVE_FUTURES,
                source, SubscriptionTier.T4_FUTURES
        );
    }

    public SubscriptionTarget promoteMonitoring(SubscriptionTarget target) {
        return copy(target, properties.getModes().getExtended(),
                SubscriptionPriority.EXTENDED_COVERAGE, SubscriptionTier.T2_EXTENDED,
                "LIQUIDITY_PROMOTED_MONITORING");
    }

    private SubscriptionTarget copy(
            SubscriptionTarget target,
            SubscriptionMode mode,
            SubscriptionPriority priority,
            SubscriptionTier tier,
            String source
    ) {
        return new SubscriptionTarget(target.instrumentToken(), target.tradingSymbol(), target.exchange(),
                mode, priority, source, target.contractIdentity(), target.instrumentMasterVersion(),
                target.underlying(), target.expiry(), target.strike(), target.instrumentType(), target.segment(),
                target.lotSize(), target.tickSize(), tier);
    }
}
