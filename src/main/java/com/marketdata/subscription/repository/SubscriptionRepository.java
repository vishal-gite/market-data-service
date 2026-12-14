package com.marketdata.subscription.repository;

import com.marketdata.subscription.model.SubscriptionMode;
import com.marketdata.subscription.model.SubscriptionRecord;
import com.marketdata.subscription.model.SubscriptionStatus;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;

public interface SubscriptionRepository {
    void upsert(SubscriptionRecord record);
    void upsertBatch(Collection<SubscriptionRecord> records);
    Optional<SubscriptionRecord> findByToken(long instrumentToken);
    List<SubscriptionRecord> findAllForReconciliation();
    List<SubscriptionRecord> findAllActive();
    List<SubscriptionRecord> findByStatus(SubscriptionStatus status);
    void updateStatusBatch(Set<Long> instrumentTokens, SubscriptionStatus status, String failureReason);
    void resetForReconnect(String allocatedConnectionId);
    void updateModeBatch(Set<Long> instrumentTokens, SubscriptionMode mode);
    void recordObservation(long instrumentToken, Instant observedAt, Instant exchangeTimestamp);
    void deleteByTokens(Set<Long> instrumentTokens);
    int countActiveSubscriptions();
}