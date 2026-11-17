package com.marketdata.connectivity.connection;

import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.model.ConnectionState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Component;

import java.time.Instant;

@Component
public class ConnectionStateManager {

    private static final Logger log = LoggerFactory.getLogger(ConnectionStateManager.class);

    private final ApplicationEventPublisher eventPublisher;

    public ConnectionStateManager(ApplicationEventPublisher eventPublisher) {
        this.eventPublisher = eventPublisher;
    }

    public record ConnectionStateChangedEvent(
            ConnectionIdentifier connectionId,
            ConnectionState previousState,
            ConnectionState newState,
            Instant timestamp
    ) {}

    public synchronized void transitionState(
            WebSocketConnection connection,
            ConnectionState newState,
            String reason
    ) {
        ConnectionState oldState = connection.getState();
        if (oldState == newState) {
            return;
        }

        connection.setState(newState);
        log.info("CONNECTION STATE TRANSITION [{}]: {} -> {} (Reason: {})",
                connection.getConnectionId(), oldState, newState, reason);

        eventPublisher.publishEvent(new ConnectionStateChangedEvent(
                connection.getConnectionId(),
                oldState,
                newState,
                Instant.now()
        ));
    }
}