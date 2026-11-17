package com.marketdata.connectivity.reconnect;

import com.marketdata.connectivity.connection.ConnectionStateManager;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.model.ConnectionState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

@Component
public class ReconnectManager {

    private static final Logger log = LoggerFactory.getLogger(ReconnectManager.class);

    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(
            Thread.ofVirtual().name("WS-Reconnect-Scheduler").factory()
    );

    private final ConnectionStateManager stateManager;
    private final ReconnectPolicy policy = ReconnectPolicy.defaultPolicy();

    public ReconnectManager(ConnectionStateManager stateManager) {
        this.stateManager = stateManager;
    }

    public void scheduleReconnect(
            WebSocketConnection connection,
            Consumer<WebSocketConnection> reconnectAction
    ) {
        connection.incrementReconnectCount();
        long attempt = connection.getReconnectCount();
        Duration backoff = policy.computeBackoff(attempt);

        stateManager.transitionState(
                connection,
                ConnectionState.RECONNECTING,
                String.format("Scheduled attempt #%d in %dms", attempt, backoff.toMillis())
        );

        log.warn("SCHEDULING RECONNECT [{}]: Attempt #{} after backoff {}ms",
                connection.getConnectionId(), attempt, backoff.toMillis());

        scheduler.schedule(() -> {
            try {
                reconnectAction.accept(connection);
            } catch (Exception e) {
                log.error("Execution of reconnect action failed for [{}]", connection.getConnectionId(), e);
            }
        }, backoff.toMillis(), TimeUnit.MILLISECONDS);
    }
}