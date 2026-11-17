package com.marketdata.subscription.manager;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.subscription.controller.exception.SubscriptionLimitExceededException;
import com.marketdata.subscription.model.SubscriptionRecord;
import com.marketdata.subscription.model.SubscriptionTarget;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.*;

@Component
public class SubscriptionCapacityManager {

    private static final Logger log = LoggerFactory.getLogger(SubscriptionCapacityManager.class);

    private final int maxPerConnectionLimit;
    private final List<String> connectionIds;
    private final Map<String, Integer> connectionTokenCounts = new LinkedHashMap<>();
    private int nextConnectionIndex;

    public SubscriptionCapacityManager(ApplicationProperties properties) {
        this.maxPerConnectionLimit = properties.provider().kite().maxTokensPerConnection();
        int configuredConnections = properties.provider().kite().maxWebsocketConnections();
        this.connectionIds = new ArrayList<>(configuredConnections);
        for (int i = 0; i < configuredConnections; i++) {
            String connectionId = "WS_CONN_" + i;
            connectionIds.add(connectionId);
            connectionTokenCounts.put(connectionId, 0);
        }
        log.info("Initialized subscription capacity: maxPerConnection={}, connections={}",
                maxPerConnectionLimit, connectionIds.size());
    }

    public synchronized void validateCapacity(int incomingNewCount, int currentActiveCount) {
        int maxTotal = connectionIds.size() * maxPerConnectionLimit;
        if (currentActiveCount + incomingNewCount > maxTotal) {
            throw new SubscriptionLimitExceededException(
                    String.format("Subscription capacity exceeded: requested=%d, current=%d, maximum=%d",
                            incomingNewCount, currentActiveCount, maxTotal)
            );
        }
    }

    public synchronized void rebuildAllocationCounts(Collection<SubscriptionRecord> records) {
        connectionIds.forEach(id -> connectionTokenCounts.put(id, 0));
        if (records == null) return;
        for (SubscriptionRecord record : records) {
            if (record.status() == com.marketdata.subscription.model.SubscriptionStatus.REMOVED) continue;
            String owner = record.allocatedConnectionId();
            if (!connectionTokenCounts.containsKey(owner)) {
                throw new IllegalStateException("Subscription is assigned to an unconfigured connection: " + owner);
            }
            connectionTokenCounts.compute(owner, (id, count) -> count + 1);
        }
    }

    public synchronized String allocateConnectionId(SubscriptionTarget target) {
        for (int offset = 0; offset < connectionIds.size(); offset++) {
            int index = (nextConnectionIndex + offset) % connectionIds.size();
            String connectionId = connectionIds.get(index);
            int current = connectionTokenCounts.get(connectionId);
            if (current < maxPerConnectionLimit) {
                connectionTokenCounts.put(connectionId, current + 1);
                nextConnectionIndex = (index + 1) % connectionIds.size();
                return connectionId;
            }
        }
        throw new SubscriptionLimitExceededException("No configured WebSocket connection has a free subscription slot");
    }

    public synchronized void releaseConnectionSlot(String connectionId) {
        Integer count = connectionTokenCounts.get(connectionId);
        if (count != null && count > 0) connectionTokenCounts.put(connectionId, count - 1);
    }

    public synchronized Map<String, Integer> connectionUtilization() {
        return Collections.unmodifiableMap(new LinkedHashMap<>(connectionTokenCounts));
    }
}
