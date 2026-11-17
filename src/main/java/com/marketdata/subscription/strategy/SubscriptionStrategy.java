package com.marketdata.subscription.strategy;

import com.marketdata.subscription.model.SubscriptionTarget;
import java.util.Set;

public interface SubscriptionStrategy {
    String getStrategyName();
    boolean isEnabled();
    Set<SubscriptionTarget> resolveTargets();
}