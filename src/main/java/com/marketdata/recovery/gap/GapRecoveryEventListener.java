package com.marketdata.recovery.gap;

import com.marketdata.connectivity.connection.ConnectionStateManager.ConnectionStateChangedEvent;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.model.ConnectionState;
import com.marketdata.subscription.model.SubscriptionRecord;
import com.marketdata.subscription.repository.SubscriptionRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.stream.Collectors;

@Component
public class GapRecoveryEventListener {

    private static final Logger log = LoggerFactory.getLogger(GapRecoveryEventListener.class);

    private final GapDetectionService gapDetectionService;
    private final SubscriptionRepository subscriptionRepository;
    private final Executor virtualThreadExecutor;

    private final Map<ConnectionIdentifier, Instant> disconnectTimestamps = new ConcurrentHashMap<>();

    public GapRecoveryEventListener(
            GapDetectionService gapDetectionService,
            SubscriptionRepository subscriptionRepository,
            @Qualifier("virtualThreadExecutor") Executor virtualThreadExecutor
    ) {
        this.gapDetectionService = gapDetectionService;
        this.subscriptionRepository = subscriptionRepository;
        this.virtualThreadExecutor = virtualThreadExecutor;
    }

    @EventListener
    public void onConnectionStateChanged(ConnectionStateChangedEvent event) {
        ConnectionIdentifier connId = event.connectionId();

        if (event.newState() == ConnectionState.DISCONNECTED || event.newState() == ConnectionState.FAILED) {
            disconnectTimestamps.putIfAbsent(connId, event.timestamp());
            log.warn("Recorded disconnect timestamp {} for connection [{}]", event.timestamp(), connId);
        } else if (event.newState() == ConnectionState.CONNECTED) {
            Instant disconnectedAt = disconnectTimestamps.remove(connId);
            if (disconnectedAt != null) {
                Instant reconnectedAt = event.timestamp();
                virtualThreadExecutor.execute(() -> {
                    Set<Long> activeTokens = subscriptionRepository.findAllActive().stream()
                            .map(SubscriptionRecord::instrumentToken)
                            .collect(Collectors.toSet());

                    if (!activeTokens.isEmpty()) {
                        gapDetectionService.detectAndRecoverGaps(
                                activeTokens, disconnectedAt, reconnectedAt, connId.value()
                        );
                    }
                });
            }
        }
    }
}