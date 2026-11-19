package com.marketdata.connectivity.angelone;

import com.marketdata.connectivity.connection.ConnectionStateManager;
import com.marketdata.connectivity.connection.ConnectionStateManager.ConnectionStateChangedEvent;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.model.ConnectionState;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Component;

/**
 * Angel One-scoped wrapper around the shared {@link ConnectionStateManager} logic, for the
 * same reason as the Dhan equivalent: the shared bean's {@link ConnectionStateChangedEvent}
 * is consumed unconditionally by Kite-oriented listeners (e.g. {@code GapRecoveryEventListener}).
 * Angel One transitions run through a private delegate and are re-published as
 * {@link AngelOneConnectionStateChangedEvent}, so they never reach Kite listeners.
 * Deliberately not a subclass, so it is not a second {@code ConnectionStateManager} bean.
 */
@Component
public class AngelOneConnectionStateManager {

    private final ConnectionStateManager delegate;

    public AngelOneConnectionStateManager(ApplicationEventPublisher eventPublisher) {
        this.delegate = new ConnectionStateManager(event -> {
            if (event instanceof ConnectionStateChangedEvent changed) {
                eventPublisher.publishEvent(new AngelOneConnectionStateChangedEvent(changed));
            } else {
                eventPublisher.publishEvent(event);
            }
        });
    }

    public void transitionState(WebSocketConnection connection, ConnectionState newState, String reason) {
        delegate.transitionState(connection, newState, reason);
    }

    /** The Angel One-scoped delegate, for reuse by shared helpers such as {@code ReconnectManager}. */
    public ConnectionStateManager delegate() {
        return delegate;
    }

    public record AngelOneConnectionStateChangedEvent(ConnectionStateChangedEvent change) {
    }
}
