package com.marketdata.connectivity.manager;

import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.model.ConnectionIdentifier;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;

public interface WebSocketConnectionManager {
    CompletableFuture<Void> startPrimaryConnection();
    CompletableFuture<Void> stopAllConnections(String reason);
    CompletableFuture<Void> forceReconnect(ConnectionIdentifier id);
    void replayActiveSubscriptions(ConnectionIdentifier id);

    default Optional<WebSocketConnection> getConnection(ConnectionIdentifier id) {
        return Optional.empty();
    }

    default Optional<WebSocketConnection> getPrimaryConnection() {
        return Optional.empty();
    }
}