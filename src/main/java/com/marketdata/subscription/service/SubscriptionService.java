package com.marketdata.subscription.service;

import com.marketdata.subscription.model.SubscriptionPlan;
import com.marketdata.subscription.model.SubscriptionRecord;
import com.marketdata.subscription.model.SubscriptionTarget;

import java.util.List;
import java.util.Set;

public interface SubscriptionService {
    void executeReconciliation();
    void subscribeManual(Set<SubscriptionTarget> targets);
    void unsubscribeManual(Set<Long> instrumentTokens);
    List<SubscriptionRecord> getAllActiveSubscriptions();
    SubscriptionRecord getSubscriptionDetails(long instrumentToken);
    void restoreActiveSubscriptionsOnReconnect(String connectionId);
}