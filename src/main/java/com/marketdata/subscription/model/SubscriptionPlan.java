package com.marketdata.subscription.model;

import java.util.Map;
import java.util.Set;

public record SubscriptionPlan(
        Set<SubscriptionTarget> tokensToSubscribe,
        Set<Long> tokensToUnsubscribe,
        Map<SubscriptionMode, Set<Long>> tokensToChangeMode
) {
    public boolean isEmpty() {
        return tokensToSubscribe.isEmpty() &&
                tokensToUnsubscribe.isEmpty() &&
                tokensToChangeMode.isEmpty();
    }

    public int totalOperations() {
        int modeCount = tokensToChangeMode.values().stream().mapToInt(Set::size).sum();
        return tokensToSubscribe.size() + tokensToUnsubscribe.size() + modeCount;
    }
}