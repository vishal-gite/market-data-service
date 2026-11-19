package com.marketdata.connectivity.websocket;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.config.application.ApplicationProperties.DhanSubscriptionMode;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.dhan.DhanConnectionStateManager;
import com.marketdata.connectivity.dhan.DhanFeedDisconnectedEvent;
import com.marketdata.connectivity.dhan.DhanInstrumentKey;
import com.marketdata.connectivity.exception.ConnectionFailedException;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.model.ConnectionState;
import com.marketdata.connectivity.rust.RustFrameForwardingBridge;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Component;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * {@code java.net.http} implementation of {@link DhanWebSocketClient}, modelled on
 * {@link JavaNetKiteWebSocketClient}. Protocol source:
 * https://dhanhq.co/docs/v2/live-market-feed/ and https://dhanhq.co/docs/v2/annexure/.
 */
@Component
public class JavaNetDhanWebSocketClient implements DhanWebSocketClient {

    private static final Logger log = LoggerFactory.getLogger(JavaNetDhanWebSocketClient.class);
    private static final ObjectMapper JSON = new ObjectMapper();
    static final int DISCONNECT_FEED_REQUEST_CODE = 12;

    private final HttpClient httpClient;
    private final HeartbeatMonitor heartbeatMonitor;
    private final DhanConnectionStateManager stateManager;
    private final RustFrameForwardingBridge rustForwardingBridge;
    private final ApplicationEventPublisher eventPublisher;
    private final MarketDataMetricsFacade metrics;
    private final String wsBaseUrl;
    private final AtomicLong unforwardedFrames = new AtomicLong();

    public JavaNetDhanWebSocketClient(
            HttpClient wsHttpClient,
            HeartbeatMonitor heartbeatMonitor,
            DhanConnectionStateManager stateManager,
            RustFrameForwardingBridge rustForwardingBridge,
            ApplicationEventPublisher eventPublisher,
            MarketDataMetricsFacade metrics,
            ApplicationProperties properties
    ) {
        this.httpClient = wsHttpClient;
        this.heartbeatMonitor = heartbeatMonitor;
        this.stateManager = stateManager;
        this.rustForwardingBridge = rustForwardingBridge;
        this.eventPublisher = eventPublisher;
        this.metrics = metrics;
        String configured = properties.provider().dhan().websocketUrl();
        this.wsBaseUrl = configured == null || configured.isBlank() ? "wss://api-feed.dhan.co" : configured.trim();
    }

    /** Builds the documented connect URL: {@code <base>?version=2&token=..&clientId=..&authType=2}. */
    static URI buildConnectUri(String wsBaseUrl, String accessToken, String clientId) {
        return URI.create(String.format("%s?version=2&token=%s&clientId=%s&authType=2",
                wsBaseUrl,
                URLEncoder.encode(accessToken, StandardCharsets.UTF_8),
                URLEncoder.encode(clientId, StandardCharsets.UTF_8)));
    }

    @Override
    public CompletableFuture<Void> connect(WebSocketConnection connection, String accessToken, String clientId) {
        if (accessToken == null || accessToken.isBlank() || clientId == null || clientId.isBlank()) {
            return CompletableFuture.failedFuture(
                    new ConnectionFailedException("Cannot connect to Dhan: access token or client id is empty"));
        }

        URI uri = buildConnectUri(wsBaseUrl, accessToken, clientId);
        stateManager.transitionState(connection, ConnectionState.CONNECTING, "Initiating Dhan socket handshake");

        DhanWebSocketFrameListener listener = new DhanWebSocketFrameListener(
                connection,
                heartbeatMonitor,
                () -> stateManager.transitionState(connection, ConnectionState.DISCONNECTED, "Socket closed or encountered error"),
                rustForwardingBridge,
                reason -> eventPublisher.publishEvent(new DhanFeedDisconnectedEvent(connection.getConnectionId(), reason)),
                unforwardedFrames,
                metrics
        );

        // No subprotocol: Dhan documents none (unlike Kite's "binary").
        return httpClient.newWebSocketBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .buildAsync(uri, listener)
                .thenAccept(ws -> {
                    connection.setSocket(ws);
                    stateManager.transitionState(connection, ConnectionState.CONNECTED, "Handshake successful");
                })
                .exceptionally(ex -> {
                    // Never log the URI: it carries the access token as a query parameter.
                    log.error("Failed to establish WebSocket handshake with Dhan at {}: {}", wsBaseUrl, ex.getMessage());
                    stateManager.transitionState(connection, ConnectionState.FAILED, "Dhan handshake failed");
                    throw new ConnectionFailedException("Dhan WebSocket handshake failed: " + ex.getMessage(), ex);
                });
    }

    @Override
    public CompletableFuture<Void> disconnect(WebSocketConnection connection, int statusCode, String reason) {
        WebSocket socket = connection.getSocket();
        if (socket == null || socket.isInputClosed() || socket.isOutputClosed()) {
            stateManager.transitionState(connection, ConnectionState.DISCONNECTED, "Socket already closed");
            return CompletableFuture.completedFuture(null);
        }

        log.info("Gracefully disconnecting Dhan socket [{}] with code: {}, reason: '{}'",
                connection.getConnectionId(), statusCode, reason);
        try {
            sendDisconnectFeed(connection);
        } catch (RuntimeException e) {
            log.debug("Dhan Disconnect Feed request not sent on [{}]: {}", connection.getConnectionId(), e.getMessage());
        }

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
    public void sendSubscribe(WebSocketConnection connection, DhanSubscriptionMode mode, Collection<DhanInstrumentKey> instruments) {
        sendBatched(connection, mode.subscribeRequestCode(), instruments, "subscribe");
    }

    @Override
    public void sendUnsubscribe(WebSocketConnection connection, DhanSubscriptionMode mode, Collection<DhanInstrumentKey> instruments) {
        sendBatched(connection, mode.unsubscribeRequestCode(), instruments, "unsubscribe");
    }

    @Override
    public void sendDisconnectFeed(WebSocketConnection connection) {
        WebSocket socket = requireConnectedSocket(connection, "disconnect");
        dispatchTextSync(socket, connection, buildDisconnectMessage(), "disconnect");
    }

    /** Frames that could not be handed to the Rust sidecar and were dropped (no Java Dhan decoder exists). */
    public long unforwardedFrameCount() {
        return unforwardedFrames.get();
    }

    private void sendBatched(WebSocketConnection connection, int requestCode,
                             Collection<DhanInstrumentKey> instruments, String operation) {
        if (instruments == null || instruments.isEmpty()) return;
        WebSocket socket = requireConnectedSocket(connection, operation);
        for (String payload : buildInstrumentMessages(requestCode, instruments)) {
            log.debug("Dispatching Dhan {} message to [{}]: {}", operation, connection.getConnectionId(), payload);
            dispatchTextSync(socket, connection, payload, operation);
        }
    }

    /**
     * Builds {@code {"RequestCode":n,"InstrumentCount":k,"InstrumentList":[{"ExchangeSegment":"NSE_EQ","SecurityId":"1333"}]}}
     * messages of at most {@link #MAX_INSTRUMENTS_PER_MESSAGE} instruments each.
     */
    static List<String> buildInstrumentMessages(int requestCode, Collection<DhanInstrumentKey> instruments) {
        List<DhanInstrumentKey> all = new ArrayList<>(instruments);
        List<String> messages = new ArrayList<>();
        for (int start = 0; start < all.size(); start += MAX_INSTRUMENTS_PER_MESSAGE) {
            List<DhanInstrumentKey> batch = all.subList(start, Math.min(all.size(), start + MAX_INSTRUMENTS_PER_MESSAGE));
            ObjectNode root = JSON.createObjectNode();
            root.put("RequestCode", requestCode);
            root.put("InstrumentCount", batch.size());
            ArrayNode list = root.putArray("InstrumentList");
            for (DhanInstrumentKey key : batch) {
                list.addObject()
                        .put("ExchangeSegment", key.segment().wireName())
                        .put("SecurityId", key.securityIdString());
            }
            messages.add(root.toString());
        }
        return messages;
    }

    static String buildDisconnectMessage() {
        return JSON.createObjectNode().put("RequestCode", DISCONNECT_FEED_REQUEST_CODE).toString();
    }

    private WebSocket requireConnectedSocket(WebSocketConnection connection, String operation) {
        if (connection == null) {
            throw new IllegalStateException("Cannot send Dhan " + operation + ": WebSocketConnection is null");
        }
        WebSocket socket = connection.getSocket();
        if (socket == null || connection.getState() != ConnectionState.CONNECTED || socket.isOutputClosed()) {
            throw new IllegalStateException(
                    "Cannot send Dhan " + operation + ": Socket [" + connection.getConnectionId() + "] is not CONNECTED");
        }
        return socket;
    }

    private void dispatchTextSync(WebSocket socket, WebSocketConnection connection, String payload, String operation) {
        try {
            socket.sendText(payload, true).get(5, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to transmit Dhan " + operation + " frame over socket [" + connection.getConnectionId() + "]", e);
        }
    }
}
