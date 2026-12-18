package com.marketdata.connectivity.websocket;

import com.marketdata.connectivity.connection.ConnectionStateManager;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.exception.ConnectionFailedException;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.model.ConnectionState;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.connectivity.rust.RustFrameForwardingBridge;
import com.marketdata.connectivity.session.BrokerSessionClient;
import com.marketdata.connectivity.session.BrokerSessionClient.Credentials;
import com.marketdata.connectivity.session.BrokerSessionProperties;
import com.marketdata.ingestion.service.MarketDataIngestionService;
import com.marketdata.observability.health.WebSocketLivenessHealthIndicator;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.net.ConnectException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.UnknownHostException;
import java.net.http.HttpClient;
import java.net.http.HttpConnectTimeoutException;
import java.net.http.WebSocket;
import java.net.http.WebSocketHandshakeException;
import java.nio.channels.UnresolvedAddressException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collection;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import javax.net.ssl.SSLHandshakeException;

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
    private final URI wsBaseUrl;
    private final Duration connectTimeout;
    private final Duration closeTimeout;
    private final BrokerSessionClient sessions;
    private final LiveGatewayOwnership ownership;
    private final ConcurrentHashMap<ConnectionIdentifier, Transport> transports = new ConcurrentHashMap<>();

    private record Transport(long generation, CompletableFuture<WebSocket> opened, CompletableFuture<Void> peerClosed,
                             AtomicBoolean closing) {
        Transport(long generation) {
            this(generation, new CompletableFuture<>(), new CompletableFuture<>(), new AtomicBoolean());
        }
    }

    public JavaNetKiteWebSocketClient(
            HttpClient wsHttpClient,
            MarketDataIngestionService ingestionService,
            HeartbeatMonitor heartbeatMonitor,
            ConnectionStateManager stateManager,
            WebSocketLivenessHealthIndicator livenessHealthIndicator,
            RustFrameForwardingBridge rustForwardingBridge,
            MarketDataMetricsFacade metrics,
            BrokerSessionProperties properties,
            BrokerSessionClient sessions,
            LiveGatewayOwnership ownership,
            @Value("${marketdata.provider.kite.websocket-url:wss://ws.kite.trade}") String wsBaseUrl,
            @Value("${marketdata.provider.kite.websocket-connect-timeout:PT10S}") Duration connectTimeout
    ) {
        this.httpClient = wsHttpClient;
        this.ingestionService = ingestionService;
        this.heartbeatMonitor = heartbeatMonitor;
        this.stateManager = stateManager;
        this.livenessHealthIndicator = livenessHealthIndicator;
        this.rustForwardingBridge = rustForwardingBridge;
        this.metrics = metrics;
        this.wsBaseUrl = properties.kiteEndpoint(wsBaseUrl, true);
        if (connectTimeout.isNegative() || connectTimeout.isZero() || connectTimeout.compareTo(Duration.ofSeconds(30)) > 0) {
            throw new IllegalArgumentException("Invalid Kite WebSocket connect timeout");
        }
        this.connectTimeout = connectTimeout;
        this.closeTimeout = properties.socketCloseTimeout();
        this.sessions = sessions;
        this.ownership = ownership;
    }

    @Override
    public CompletableFuture<Void> connect(WebSocketConnection connection, Credentials credentials) {
        if (!sessions.isUsable(credentials.generation())) {
            return CompletableFuture.failedFuture(new ConnectionFailedException("Kite session unavailable"));
        }
        var id = connection.getConnectionId();
        var transport = new Transport(credentials.generation());
        if (transports.putIfAbsent(id, transport) != null) {
            return CompletableFuture.failedFuture(new ConnectionFailedException("Prior Kite socket closure is unconfirmed"));
        }
        URI uri = URI.create(wsBaseUrl + "?api_key=" + encode(credentials.apiKey())
                + "&access_token=" + encode(credentials.accessToken()));

        stateManager.transitionState(connection, ConnectionState.CONNECTING, "Initiating socket handshake");

        WebSocketFrameListener listener = new WebSocketFrameListener(
                connection,
                ingestionService,
                heartbeatMonitor,
                livenessHealthIndicator,
                () -> {
                    // Spring may be destroying event listeners while the HTTP client receives a close.
                    if (ownership.acceptsLiveWork()) {
                        stateManager.transitionState(connection, ConnectionState.DISCONNECTED, "Socket closed or encountered error");
                    }
                },
                rustForwardingBridge,
                metrics,
                () -> ownership.acceptsLiveWork() && !transport.closing().get() && sessions.isUsable(credentials.generation()),
                () -> confirmClosure(id, transport)
        );

        return httpClient.newWebSocketBuilder()
                .connectTimeout(connectTimeout)
                .subprotocols("binary")
                .buildAsync(uri, listener)
                .thenAccept(ws -> {
                    synchronized (connection) {
                        if (transports.get(id) == transport && !transport.closing().get()) {
                            connection.setSocket(ws);
                            stateManager.transitionState(connection, ConnectionState.CONNECTED, "Handshake successful");
                        }
                    }
                    transport.opened().complete(ws);
                })
                .exceptionally(ex -> {
                    if (noUpgrade(ex)) {
                        confirmClosure(id, transport);
                    }
                    var failure = new ConnectionFailedException("Kite WebSocket handshake failed");
                    transport.opened().completeExceptionally(failure);
                    stateManager.transitionState(connection, ConnectionState.FAILED, "Kite WebSocket handshake failed");
                    throw failure;
                });
    }

    @Override
    public CompletableFuture<Void> disconnect(WebSocketConnection connection, int statusCode, String reason) {
        var id = connection.getConnectionId();
        var transport = transports.get(id);
        if (transport == null) {
            if (ownership.acceptsLiveWork()) {
                stateManager.transitionState(connection, ConnectionState.DISCONNECTED, "Socket already closed");
            }
            return CompletableFuture.completedFuture(null);
        }
        if (transport.closing().compareAndSet(false, true)) {
            transport.opened().thenAccept(socket -> {
                if (transport.peerClosed().isCompletedExceptionally()) {
                    socket.abort();
                } else if (!socket.isOutputClosed()) {
                    socket.sendClose(statusCode, reason);
                }
            });
            transport.peerClosed().orTimeout(closeTimeout.toMillis(), TimeUnit.MILLISECONDS).exceptionally(failure -> {
                transport.opened().thenAccept(WebSocket::abort);
                log.warn("Kite socket [{}] did not confirm closure; its allocation remains reserved", id);
                if (ownership.acceptsLiveWork()) {
                    stateManager.transitionState(connection, ConnectionState.FAILED, "Kite socket closure unconfirmed");
                }
                return null;
            });
        }
        return transport.peerClosed();
    }

    private void confirmClosure(ConnectionIdentifier id, Transport transport) {
        if (!transport.peerClosed().isCompletedExceptionally()) {
            transports.remove(id, transport);
            transport.peerClosed().complete(null);
        }
    }

    private boolean noUpgrade(Throwable failure) {
        var cause = failure.getCause() == null ? failure : failure.getCause();
        return cause instanceof WebSocketHandshakeException || cause instanceof ConnectException
                || cause instanceof UnknownHostException || cause instanceof UnresolvedAddressException
                || cause instanceof HttpConnectTimeoutException || cause instanceof SSLHandshakeException;
    }

    private String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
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
        var transport = transports.get(connection.getConnectionId());
        if (socket == null || connection.getState() != ConnectionState.CONNECTED || socket.isOutputClosed()
                || transport != null && (transport.closing().get() || !sessions.isUsable(transport.generation()))) {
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
