package com.marketdata.connectivity.websocket;

import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.session.BrokerSessionClient.Credentials;

import java.util.Collection;
import java.util.concurrent.CompletableFuture;

public interface KiteWebSocketClient {
    CompletableFuture<Void> connect(WebSocketConnection connection, Credentials credentials);
    CompletableFuture<Void> disconnect(WebSocketConnection connection, int statusCode, String reason);
    void sendSubscribe(WebSocketConnection connection, Collection<Long> instrumentTokens);
    void sendUnsubscribe(WebSocketConnection connection, Collection<Long> instrumentTokens);
    void sendSetMode(WebSocketConnection connection, String mode, Collection<Long> instrumentTokens);
}
