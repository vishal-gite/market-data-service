package com.marketdata.subscription.selection;

import com.marketdata.subscription.model.SubscriptionTarget;

public record RankedCandidate(
        SubscriptionTarget target,
        String coverageGroup,
        boolean requiredCoverage,
        double score,
        String rankingReason,
        LiquidityObservation observation
) {}
