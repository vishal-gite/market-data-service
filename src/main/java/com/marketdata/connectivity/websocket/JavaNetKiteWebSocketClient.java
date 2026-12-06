package com.marketdata.connectivity.websocket;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.connectivity.connection.ConnectionStateManager;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.exception.ConnectionFailedException;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.model.ConnectionState;
import com.marketdata.connectivity.rust.RustFrameForwardingBridge;
import com.marketdata.ingestion.service.MarketDataIngestionService;
import com.marketdata.observability.health.WebSocketLivenessHealthIndicator;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.time.Duration;
import java.util.Collection;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Component
public class JavaNetKiteWebSocketClient implements KiteWebSocketClient {

    private static final Logger log = LoggerFactory.getLogger(JavaNetKiteWebSocketClient.class);

    private final HttpClient httpClient;
    private final MarketDataIngestionService ingestionService;
    private final HeartbeatMonitor heartbeatMonitor;
    private final ConnectionStateManager stateManager;
    private final WebSocketLivenessHealthIndicator livenessHealthIndicator;
    private final RustFrameForwardingBridge rustForwardingBridge;
    private final MarketDataMetricsFacade metrics;
    private final String wsBaseUrl;
    private final String apiKey;

    public JavaNetKiteWebSocketClient(
            HttpClient wsHttpClient,
            MarketDataIngestionService ingestionService,
            HeartbeatMonitor heartbeatMonitor,
            ConnectionStateManager stateManager,
            WebSocketLivenessHealthIndicator livenessHealthIndicator,
            RustFrameForwardingBridge rustForwardingBridge,
            MarketDataMetricsFacade metrics,
            ApplicationProperties properties,
            @Value("${marketdata.provider.kite.websocket-url:wss://ws.kite.trade}") String wsBaseUrl
    ) {
        this.httpClient = wsHttpClient;
        this.ingestionService = ingestionService;
        this.heartbeatMonitor = heartbeatMonitor;
        this.stateManager = stateManager;
        this.livenessHealthIndicator = livenessHealthIndicator;
        this.rustForwardingBridge = rustForwardingBridge;
        this.metrics = metrics;
        this.wsBaseUrl = wsBaseUrl;
        this.apiKey = properties.provider().kite().apiKey();
    }

    @Override
    public CompletableFuture<Void> connect(WebSocketConnection connection, String accessToken) {
        if (accessToken == null || accessToken.isBlank()) {
            return CompletableFuture.failedFuture(
                    new ConnectionFailedException("Cannot connect: Decrypted access token is empty or null")
            );
        }

        String fullUrl = String.format("%s?api_key=%s&access_token=%s", wsBaseUrl, apiKey, accessToken);
        URI uri = URI.create(fullUrl);

        stateManager.transitionState(connection, ConnectionState.CONNECTING, "Initiating socket handshake");

        WebSocketFrameListener listener = new WebSocketFrameListener(
                connection,
                ingestionService,
                heartbeatMonitor,
                livenessHealthIndicator,
                () -> stateManager.transitionState(connection, ConnectionState.DISCONNECTED, "Socket closed or encountered error"),
                rustForwardingBridge,
                metrics
        );

        return httpClient.newWebSocketBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .subprotocols("binary")
                .buildAsync(uri, listener)
                .thenAccept(ws -> {
                    // Synchronized to pair with ConnectionHealthMonitorImpl's matching synchronized
                    // re-validation block: prevents the health monitor from aborting this brand-new
                    // socket based on a stale liveness observation of the connection's previous one.
                    synchronized (connection) {
                        connection.setSocket(ws);
                        stateManager.transitionState(connection, ConnectionState.CONNECTED, "Handshake successful");
                    }
                })
                .exceptionally(ex -> {
                    log.error("Failed to establish WebSocket handshake with Kite at {}", wsBaseUrl, ex);
                    stateManager.transitionState(connection, ConnectionState.FAILED, ex.getMessage());
                    throw new ConnectionFailedException("WebSocket handshake failed: " + ex.getMessage(), ex);
                });
    }

    @Override
    public CompletableFuture<Void> disconnect(WebSocketConnection connection, int statusCode, String reason) {
        WebSocket socket = connection.getSocket();
        if (socket == null || socket.isInputClosed() || socket.isOutputClosed()) {
            stateManager.transitionState(connection, ConnectionState.DISCONNECTED, "Socket already closed");
            return CompletableFuture.completedFuture(null);
        }

        log.info("Gracefully disconnecting socket [{}] with code: {}, reason: '{}'",
                connection.getConnectionId(), statusCode, reason);

        return socket.sendClose(statusCode, reason)
                .thenRun(() -> stateManager.transitionState(connection, ConnectionState.DISCONNECTED, reason))
                .exceptionally(ex -> {
                    log.warn("Error during graceful sendClose. Forcing socket abort on [{}]", connection.getConnectionId());
                    socket.abort();
                    stateManager.transitionState(connection, ConnectionState.DISCONNECTED, "Aborted");
                    return null;
                });
    }

    @Override
    public void sendSubscribe(WebSocketConnection connection, Collection<Long> instrumentTokens) {
        if (instrumentTokens == null || instrumentTokens.isEmpty()) return;
        WebSocket socket = requireConnectedSocket(connection, "subscribe");

        String tokensJson = instrumentTokens.stream().map(String::valueOf).collect(Collectors.joining(","));
        String payload = String.format("{\"a\":\"subscribe\",\"v\":[%s]}", tokensJson);

        log.debug("Dispatching subscribe message to [{}]: {}", connection.getConnectionId(), payload);
        dispatchTextSync(socket, connection, payload, "subscribe");
    }

    @Override
    public void sendUnsubscribe(WebSocketConnection connection, Collection<Long> instrumentTokens) {
        if (instrumentTokens == null || instrumentTokens.isEmpty()) return;
        WebSocket socket = requireConnectedSocket(connection, "unsubscribe");

        String tokensJson = instrumentTokens.stream().map(String::valueOf).collect(Collectors.joining(","));
        String payload = String.format("{\"a\":\"unsubscribe\",\"v\":[%s]}", tokensJson);

        log.debug("Dispatching unsubscribe message to [{}]: {}", connection.getConnectionId(), payload);
        dispatchTextSync(socket, connection, payload, "unsubscribe");
    }

    @Override
    public void sendSetMode(WebSocketConnection connection, String mode, Collection<Long> instrumentTokens) {
        if (instrumentTokens == null || instrumentTokens.isEmpty()) return;
        WebSocket socket = requireConnectedSocket(connection, "mode");

        String tokensJson = instrumentTokens.stream().map(String::valueOf).collect(Collectors.joining(","));
        String payload = String.format("{\"a\":\"mode\",\"v\":[\"%s\",[%s]]}", mode.toLowerCase(), tokensJson);

        log.debug("Dispatching setMode message to [{}]: {}", connection.getConnectionId(), payload);
        dispatchTextSync(socket, connection, payload, "mode");
    }

    private WebSocket requireConnectedSocket(WebSocketConnection connection, String operation) {
        if (connection == null) {
            throw new IllegalStateException("Cannot send " + operation + ": WebSocketConnection is null");
        }
        WebSocket socket = connection.getSocket();
        if (socket == null || connection.getState() != ConnectionState.CONNECTED || socket.isOutputClosed()) {
            throw new IllegalStateException(
                    "Cannot send " + operation + ": Socket [" + connection.getConnectionId() + "] is not CONNECTED"
            );
        }
        return socket;
    }

    private void dispatchTextSync(WebSocket socket, WebSocketConnection connection, String payload, String operation) {
        try {
            socket.sendText(payload, true).get(5, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to transmit " + operation + " frame over socket [" + connection.getConnectionId() + "]", e
            );
        }
    }
}