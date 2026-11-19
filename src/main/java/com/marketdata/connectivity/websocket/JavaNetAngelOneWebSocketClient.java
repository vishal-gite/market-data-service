package com.marketdata.connectivity.websocket;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.marketdata.auth.service.AngelOneSession;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.config.application.ApplicationProperties.AngelOneSubscriptionMode;
import com.marketdata.connectivity.angelone.AngelOneConnectionStateManager;
import com.marketdata.connectivity.angelone.AngelOneExchangeType;
import com.marketdata.connectivity.angelone.AngelOneHandshakeRejectedEvent;
import com.marketdata.connectivity.angelone.AngelOneInstrumentKey;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.exception.ConnectionFailedException;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.model.ConnectionState;
import com.marketdata.connectivity.rust.RustFrameForwardingBridge;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Component;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.net.http.WebSocketHandshakeException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * {@code java.net.http} implementation of {@link AngelOneWebSocketClient}, modelled on
 * {@link JavaNetDhanWebSocketClient}. Protocol source: official "WebSocket Streaming 2.0" docs
 * (https://smartapi.angelbroking.com/docs/WebSocket2) and the official SDK's
 * {@code SmartApi/smartWebSocketV2.py}.
 *
 * <p>{@code java.net.http.WebSocket} forbids a new {@code sendText} while a previous one is
 * outstanding, so every text send (heartbeat, subscribe, unsubscribe) is serialized per socket.</p>
 */
@Component
public class JavaNetAngelOneWebSocketClient implements AngelOneWebSocketClient {

    private static final Logger log = LoggerFactory.getLogger(JavaNetAngelOneWebSocketClient.class);
    private static final ObjectMapper JSON = new ObjectMapper();
    static final String DEFAULT_WEBSOCKET_URL = "wss://smartapisocket.angelone.in/smart-stream";
    static final String HEARTBEAT_MESSAGE = "ping";
    static final int ACTION_SUBSCRIBE = 1;
    static final int ACTION_UNSUBSCRIBE = 0;
    static final int CORRELATION_ID_LENGTH = 10;

    private final HttpClient httpClient;
    private final HeartbeatMonitor heartbeatMonitor;
    private final AngelOneConnectionStateManager stateManager;
    private final RustFrameForwardingBridge rustForwardingBridge;
    private final ApplicationEventPublisher eventPublisher;
    private final MarketDataMetricsFacade metrics;
    private final ScheduledExecutorService heartbeatScheduler;
    private final URI websocketUri;
    private final AtomicLong unforwardedFrames = new AtomicLong();
    private final AtomicLong errorResponses = new AtomicLong();
    private final AtomicLong correlationSequence = new AtomicLong();
    private final Map<ConnectionIdentifier, ScheduledFuture<?>> heartbeats = new ConcurrentHashMap<>();

    @Autowired
    public JavaNetAngelOneWebSocketClient(
            HttpClient wsHttpClient,
            HeartbeatMonitor heartbeatMonitor,
            AngelOneConnectionStateManager stateManager,
            RustFrameForwardingBridge rustForwardingBridge,
            ApplicationEventPublisher eventPublisher,
            MarketDataMetricsFacade metrics,
            ApplicationProperties properties
    ) {
        this(wsHttpClient, heartbeatMonitor, stateManager, rustForwardingBridge, eventPublisher, metrics, properties,
                Executors.newSingleThreadScheduledExecutor(runnable -> {
                    Thread thread = new Thread(runnable, "angel-one-ws-heartbeat");
                    thread.setDaemon(true);
                    return thread;
                }));
    }

    JavaNetAngelOneWebSocketClient(
            HttpClient wsHttpClient,
            HeartbeatMonitor heartbeatMonitor,
            AngelOneConnectionStateManager stateManager,
            RustFrameForwardingBridge rustForwardingBridge,
            ApplicationEventPublisher eventPublisher,
            MarketDataMetricsFacade metrics,
            ApplicationProperties properties,
            ScheduledExecutorService heartbeatScheduler
    ) {
        this.httpClient = wsHttpClient;
        this.heartbeatMonitor = heartbeatMonitor;
        this.stateManager = stateManager;
        this.rustForwardingBridge = rustForwardingBridge;
        this.eventPublisher = eventPublisher;
        this.metrics = metrics;
        this.heartbeatScheduler = heartbeatScheduler;
        String configured = properties.provider().angelOne().websocketUrl();
        this.websocketUri = URI.create(configured == null || configured.isBlank() ? DEFAULT_WEBSOCKET_URL : configured.trim());
    }

    /** The documented upgrade-request auth headers; the JWT carries a "Bearer " prefix, as the official SDK sends it. */
    static Map<String, String> buildAuthHeaders(AngelOneSession session, String apiKey, String clientCode) {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("Authorization", "Bearer " + session.jwtToken());
        headers.put("x-api-key", apiKey);
        headers.put("x-client-code", clientCode);
        headers.put("x-feed-token", session.feedToken());
        return headers;
    }

    @Override
    public CompletableFuture<Void> connect(WebSocketConnection connection, AngelOneSession session, String apiKey, String clientCode) {
        if (session == null || apiKey == null || apiKey.isBlank() || clientCode == null || clientCode.isBlank()) {
            return CompletableFuture.failedFuture(
                    new ConnectionFailedException("Cannot connect to Angel One: session, api key or client code is missing"));
        }
        stopHeartbeat(connection.getConnectionId());
        stateManager.transitionState(connection, ConnectionState.CONNECTING, "Initiating Angel One socket handshake");

        AngelOneWebSocketFrameListener listener = new AngelOneWebSocketFrameListener(
                connection,
                heartbeatMonitor,
                () -> {
                    stopHeartbeat(connection.getConnectionId());
                    stateManager.transitionState(connection, ConnectionState.DISCONNECTED, "Socket closed or encountered error");
                },
                rustForwardingBridge,
                (code, message) -> errorResponses.incrementAndGet(),
                unforwardedFrames,
                metrics
        );

        WebSocket.Builder builder = httpClient.newWebSocketBuilder().connectTimeout(Duration.ofSeconds(10));
        buildAuthHeaders(session, apiKey, clientCode).forEach(builder::header);
        return builder.buildAsync(websocketUri, listener)
                .thenAccept(ws -> {
                    connection.setSocket(ws);
                    stateManager.transitionState(connection, ConnectionState.CONNECTED, "Handshake successful");
                    startHeartbeat(connection);
                })
                .exceptionally(ex -> {
                    // Never log headers: they carry the JWT and feed token.
                    Optional<WebSocketHandshakeException> handshake = findHandshakeException(ex);
                    int status = handshake.map(h -> h.getResponse().statusCode()).orElse(-1);
                    log.error("Failed to establish WebSocket handshake with Angel One at {} (HTTP {}): {}",
                            websocketUri, status, ex.getMessage());
                    if (status == 401) {
                        String errorMessage = handshake.get().getResponse().headers()
                                .firstValue("x-error-message").orElse("");
                        eventPublisher.publishEvent(new AngelOneHandshakeRejectedEvent(
                                connection.getConnectionId(), status, errorMessage));
                    }
                    stateManager.transitionState(connection, ConnectionState.FAILED, "Angel One handshake failed");
                    throw new ConnectionFailedException("Angel One WebSocket handshake failed: " + ex.getMessage(), ex);
                });
    }

    static Optional<WebSocketHandshakeException> findHandshakeException(Throwable error) {
        for (Throwable t = error; t != null; t = t.getCause()) {
            if (t instanceof WebSocketHandshakeException handshake) {
                return Optional.of(handshake);
            }
            if (t.getCause() == t) {
                break;
            }
        }
        return Optional.empty();
    }

    @Override
    public CompletableFuture<Void> disconnect(WebSocketConnection connection, int statusCode, String reason) {
        stopHeartbeat(connection.getConnectionId());
        WebSocket socket = connection.getSocket();
        if (socket == null || socket.isInputClosed() || socket.isOutputClosed()) {
            stateManager.transitionState(connection, ConnectionState.DISCONNECTED, "Socket already closed");
            return CompletableFuture.completedFuture(null);
        }
        log.info("Gracefully disconnecting Angel One socket [{}] with code: {}, reason: '{}'",
                connection.getConnectionId(), statusCode, reason);
        CompletableFuture<WebSocket> close;
        synchronized (socket) {
            close = socket.sendClose(statusCode, reason);
        }
        return close
                .thenRun(() -> stateManager.transitionState(connection, ConnectionState.DISCONNECTED, reason))
                .exceptionally(ex -> {
                    log.warn("Error during graceful sendClose. Forcing socket abort on [{}]", connection.getConnectionId());
                    socket.abort();
                    stateManager.transitionState(connection, ConnectionState.DISCONNECTED, "Aborted");
                    return null;
                });
    }

    @Override
    public void sendSubscribe(WebSocketConnection connection, AngelOneSubscriptionMode mode, Collection<AngelOneInstrumentKey> instruments) {
        sendBatched(connection, ACTION_SUBSCRIBE, mode, instruments, "subscribe");
    }

    @Override
    public void sendUnsubscribe(WebSocketConnection connection, AngelOneSubscriptionMode mode, Collection<AngelOneInstrumentKey> instruments) {
        sendBatched(connection, ACTION_UNSUBSCRIBE, mode, instruments, "unsubscribe");
    }

    @Override
    public void sendHeartbeat(WebSocketConnection connection) {
        WebSocket socket = requireConnectedSocket(connection, "heartbeat");
        dispatchTextSync(socket, connection, HEARTBEAT_MESSAGE, "heartbeat");
    }

    /** Frames that could not be handed to the Rust sidecar and were dropped (no Java Angel One decoder exists). */
    public long unforwardedFrameCount() {
        return unforwardedFrames.get();
    }

    /** JSON error responses (e.g. E1001/E1002) received across all connections. */
    public long errorResponseCount() {
        return errorResponses.get();
    }

    boolean isHeartbeatActive(ConnectionIdentifier id) {
        ScheduledFuture<?> future = heartbeats.get(id);
        return future != null && !future.isDone();
    }

    private void startHeartbeat(WebSocketConnection connection) {
        long periodMs = HEARTBEAT_INTERVAL.toMillis();
        ScheduledFuture<?> future = heartbeatScheduler.scheduleAtFixedRate(() -> {
            try {
                if (connection.getState() == ConnectionState.CONNECTED) {
                    sendHeartbeat(connection);
                }
            } catch (RuntimeException e) {
                log.warn("Angel One heartbeat failed on [{}]: {}", connection.getConnectionId(), e.getMessage());
            }
        }, periodMs, periodMs, TimeUnit.MILLISECONDS);
        ScheduledFuture<?> previous = heartbeats.put(connection.getConnectionId(), future);
        if (previous != null) {
            previous.cancel(false);
        }
    }

    private void stopHeartbeat(ConnectionIdentifier id) {
        ScheduledFuture<?> future = heartbeats.remove(id);
        if (future != null) {
            future.cancel(false);
        }
    }

    private void sendBatched(WebSocketConnection connection, int action, AngelOneSubscriptionMode mode,
                             Collection<AngelOneInstrumentKey> instruments, String operation) {
        if (instruments == null || instruments.isEmpty()) return;
        WebSocket socket = requireConnectedSocket(connection, operation);
        for (String payload : buildRequestMessages(action, mode, instruments, this::nextCorrelationId)) {
            log.debug("Dispatching Angel One {} message to [{}]: {}", operation, connection.getConnectionId(), payload);
            dispatchTextSync(socket, connection, payload, operation);
        }
    }

    /** A 10-character alphanumeric correlation id (docs: optional, echoed back in error responses). */
    String nextCorrelationId() {
        return String.format("ao%08d", correlationSequence.incrementAndGet() % 100_000_000L);
    }

    /**
     * Builds {@code {"correlationID":"..","action":1,"params":{"mode":2,"tokenList":[{"exchangeType":1,"tokens":["2885"]}]}}}
     * messages of at most {@link #MAX_TOKENS_PER_MESSAGE} tokens each, grouping tokens by exchange
     * type in first-seen order within each message.
     */
    static List<String> buildRequestMessages(int action, AngelOneSubscriptionMode mode,
                                             Collection<AngelOneInstrumentKey> instruments,
                                             java.util.function.Supplier<String> correlationIds) {
        List<AngelOneInstrumentKey> all = new ArrayList<>(new java.util.LinkedHashSet<>(instruments));
        List<String> messages = new ArrayList<>();
        for (int start = 0; start < all.size(); start += MAX_TOKENS_PER_MESSAGE) {
            List<AngelOneInstrumentKey> batch = all.subList(start, Math.min(all.size(), start + MAX_TOKENS_PER_MESSAGE));
            Map<AngelOneExchangeType, List<String>> grouped = new LinkedHashMap<>();
            for (AngelOneInstrumentKey key : batch) {
                grouped.computeIfAbsent(key.exchangeType(), ignored -> new ArrayList<>()).add(key.tokenString());
            }
            ObjectNode root = JSON.createObjectNode();
            root.put("correlationID", correlationIds.get());
            root.put("action", action);
            ObjectNode params = root.putObject("params");
            params.put("mode", mode.code());
            ArrayNode tokenList = params.putArray("tokenList");
            grouped.forEach((type, tokens) -> {
                ObjectNode entry = tokenList.addObject();
                entry.put("exchangeType", type.code());
                ArrayNode tokenArray = entry.putArray("tokens");
                tokens.forEach(tokenArray::add);
            });
            messages.add(root.toString());
        }
        return messages;
    }

    private WebSocket requireConnectedSocket(WebSocketConnection connection, String operation) {
        if (connection == null) {
            throw new IllegalStateException("Cannot send Angel One " + operation + ": WebSocketConnection is null");
        }
        WebSocket socket = connection.getSocket();
        if (socket == null || connection.getState() != ConnectionState.CONNECTED || socket.isOutputClosed()) {
            throw new IllegalStateException(
                    "Cannot send Angel One " + operation + ": Socket [" + connection.getConnectionId() + "] is not CONNECTED");
        }
        return socket;
    }

    private void dispatchTextSync(WebSocket socket, WebSocketConnection connection, String payload, String operation) {
        try {
            synchronized (socket) {
                socket.sendText(payload, true).get(5, TimeUnit.SECONDS);
            }
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalStateException(
                    "Failed to transmit Angel One " + operation + " frame over socket [" + connection.getConnectionId() + "]", e);
        }
    }

    @PreDestroy
    public void shutdown() {
        heartbeats.values().forEach(future -> future.cancel(false));
        heartbeats.clear();
        heartbeatScheduler.shutdownNow();
    }
}
