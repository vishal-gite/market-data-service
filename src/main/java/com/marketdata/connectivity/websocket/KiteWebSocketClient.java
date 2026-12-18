package com.marketdata.connectivity.websocket;

import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.session.BrokerSessionClient.Credentials;

import java.util.Collection;
import java.util.concurrent.CompletableFuture;

public interface KiteWebSocketClient {
    class NoSocketSlotException extends RuntimeException {
        NoSocketSlotException() {
            super("No available Kite socket slot");
        }
    }

    CompletableFuture<Void> connect(WebSocketConnection connection, Credentials credentials);
    CompletableFuture<Void> disconnect(WebSocketConnection connection, int statusCode, String reason);
    boolean hasUnconfirmedSockets();
    void sendSubscribe(WebSocketConnection connection, Collection<Long> instrumentTokens);
    void sendUnsubscribe(WebSocketConnection connection, Collection<Long> instrumentTokens);
    void sendSetMode(WebSocketConnection connection, String mode, Collection<Long> instrumentTokens);
}
