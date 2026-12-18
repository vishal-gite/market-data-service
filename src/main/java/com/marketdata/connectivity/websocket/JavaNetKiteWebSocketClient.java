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
import jakarta.annotation.PreDestroy;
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
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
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
    // Includes in-flight upgrades and retired transports whose peer never confirmed closure.
    // The size and transport registrations are changed together under this set's lock.
    private final Set<Transport> outstanding = new HashSet<>();

    private static final class Transport {
        final long generation;
        final CompletableFuture<WebSocket> opened = new CompletableFuture<>();
        final CompletableFuture<Void> terminal = new CompletableFuture<>();
        volatile boolean closing;
        CompletableFuture<Void> closeWait;

        Transport(long generation) {
            this.generation = generation;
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
        if (!ownership.acceptsLiveWork() || !sessions.isUsable(credentials.generation())) {
            return CompletableFuture.failedFuture(new ConnectionFailedException("Kite session unavailable"));
        }
        URI uri = URI.create(wsBaseUrl + "?api_key=" + encode(credentials.apiKey())
                + "&access_token=" + encode(credentials.accessToken()));
        var id = connection.getConnectionId();
        var transport = new Transport(credentials.generation());
        synchronized (connection) {
            synchronized (outstanding) {
                if (transports.containsKey(id) || !sessions.claimSockets(outstanding.size() + 1)) {
                    return CompletableFuture.failedFuture(new NoSocketSlotException());
                }
                outstanding.add(transport);
                transports.put(id, transport);
            }
            stateManager.transitionState(connection, ConnectionState.CONNECTING, "Initiating socket handshake");
        }

        WebSocketFrameListener listener = new WebSocketFrameListener(
                connection,
                ingestionService,
                heartbeatMonitor,
                livenessHealthIndicator,
                rustForwardingBridge,
                metrics,
                () -> usable(transport),
                (socket, peerClosed) -> finishTransport(connection, transport, peerClosed, ConnectionState.DISCONNECTED,
                        "Kite socket ended")
        );

        CompletableFuture<WebSocket> handshake;
        if (!usable(transport)) {
            finishTransport(connection, transport, true, ConnectionState.DISCONNECTED, "Kite socket attempt superseded");
            return CompletableFuture.failedFuture(new ConnectionFailedException("Kite socket no longer current"));
        }
        try {
            handshake = httpClient.newWebSocketBuilder().connectTimeout(connectTimeout)
                    .subprotocols("binary").buildAsync(uri, listener);
        } catch (RuntimeException failure) {
            handshake = CompletableFuture.failedFuture(failure);
        }
        return handshake.handle((socket, error) -> {
                    if (error != null) {
                        var failure = new ConnectionFailedException("Kite WebSocket handshake failed");
                        finishTransport(connection, transport, noUpgrade(error), ConnectionState.FAILED, failure.getMessage());
                        transport.opened.completeExceptionally(failure);
                        throw failure;
                    }
                    return socket;
                })
                .thenCompose(socket -> {
                    boolean installed;
                    synchronized (connection) {
                        installed = transports.get(id) == transport && usable(transport);
                        if (installed) {
                            connection.setSocket(socket);
                            stateManager.transitionState(connection, ConnectionState.CONNECTED, "Handshake successful");
                        }
                    }
                    transport.opened.complete(socket);
                    if (installed) return CompletableFuture.completedFuture(null);
                    return close(connection, transport, 1000, "Kite socket no longer current").thenCompose(ignored ->
                            CompletableFuture.failedFuture(new ConnectionFailedException("Kite socket no longer current")));
                });
    }

    @Override
    public CompletableFuture<Void> disconnect(WebSocketConnection connection, int statusCode, String reason) {
        synchronized (connection) {
            var transport = transports.get(connection.getConnectionId());
            return transport == null ? CompletableFuture.completedFuture(null) : close(connection, transport, statusCode, reason);
        }
    }

    private CompletableFuture<Void> close(WebSocketConnection connection, Transport transport, int status, String reason) {
        synchronized (connection) {
            if (transport.closeWait == null) {
                transport.closing = true;
                // A caller deadline leaves the actual termination signal and the slot charge intact.
                transport.closeWait = transport.terminal.copy().orTimeout(closeTimeout.toMillis(), TimeUnit.MILLISECONDS)
                        .whenComplete((ignored, failure) -> {
                            if (failure != null && detach(connection, transport, ConnectionState.FAILED,
                                    "Kite socket closure unconfirmed")) {
                                log.warn("Kite socket [{}] did not confirm closure; its slot remains reserved",
                                        connection.getConnectionId());
                            }
                        });
                transport.opened.thenAccept(socket -> {
                    if (!socket.isOutputClosed()) socket.sendClose(status, reason);
                });
            }
            return transport.closeWait.copy();
        }
    }

    private void finishTransport(WebSocketConnection connection, Transport transport, boolean confirmed,
                                 ConnectionState state, String reason) {
        synchronized (connection) {
            synchronized (outstanding) {
                if (confirmed) outstanding.remove(transport);
            }
            detach(connection, transport, state, reason);
        }
        if (confirmed) {
            transport.terminal.complete(null);
        } else {
            log.warn("Kite socket [{}] ended without peer confirmation; its slot remains reserved",
                    connection.getConnectionId());
            transport.terminal.completeExceptionally(new ConnectionFailedException("Kite socket closure unconfirmed"));
        }
    }

    private boolean detach(WebSocketConnection connection, Transport transport, ConnectionState state, String reason) {
        synchronized (connection) {
            transport.closing = true;
            synchronized (outstanding) {
                if (!transports.remove(connection.getConnectionId(), transport)) return false;
            }
            connection.setSocket(null);
            // An HTTP callback can outlive the Spring listeners during shutdown.
            if (ownership.acceptsLiveWork()) stateManager.transitionState(connection, state, reason);
            return true;
        }
    }

    @Override
    public boolean hasUnconfirmedSockets() {
        synchronized (outstanding) {
            return !outstanding.isEmpty();
        }
    }

    @PreDestroy
    void abortUnconfirmedSockets() {
        List<Transport> retained;
        synchronized (outstanding) {
            retained = List.copyOf(outstanding);
        }
        for (var transport : retained) transport.opened.thenAccept(WebSocket::abort);
    }

    private boolean usable(Transport transport) {
        return !transport.closing && ownership.acceptsLiveWork() && sessions.isUsable(transport.generation);
    }

    private boolean noUpgrade(Throwable failure) {
        var cause = failure instanceof CompletionException && failure.getCause() != null ? failure.getCause() : failure;
        if (cause instanceof WebSocketHandshakeException rejected) {
            // A malformed 101 response can still mean the peer upgraded.
            return rejected.getResponse() != null && rejected.getResponse().statusCode() != 101;
        }
        return cause instanceof ConnectException || cause instanceof UnknownHostException
                || cause instanceof UnresolvedAddressException || cause instanceof HttpConnectTimeoutException
                || cause instanceof SSLHandshakeException;
    }

    private String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }

    @Override
    public void sendSubscribe(WebSocketConnection connection, Collection<Long> instrumentTokens) {
        if (instrumentTokens == null || instrumentTokens.isEmpty()) return;
        String tokensJson = instrumentTokens.stream().map(String::valueOf).collect(Collectors.joining(","));
        String payload = String.format("{\"a\":\"subscribe\",\"v\":[%s]}", tokensJson);

        dispatchTextSync(connection, payload, "subscribe");
    }

    @Override
    public void sendUnsubscribe(WebSocketConnection connection, Collection<Long> instrumentTokens) {
        if (instrumentTokens == null || instrumentTokens.isEmpty()) return;
        String tokensJson = instrumentTokens.stream().map(String::valueOf).collect(Collectors.joining(","));
        String payload = String.format("{\"a\":\"unsubscribe\",\"v\":[%s]}", tokensJson);

        dispatchTextSync(connection, payload, "unsubscribe");
    }

    @Override
    public void sendSetMode(WebSocketConnection connection, String mode, Collection<Long> instrumentTokens) {
        if (instrumentTokens == null || instrumentTokens.isEmpty()) return;
        String tokensJson = instrumentTokens.stream().map(String::valueOf).collect(Collectors.joining(","));
        String payload = String.format("{\"a\":\"mode\",\"v\":[\"%s\",[%s]]}", mode.toLowerCase(), tokensJson);

        dispatchTextSync(connection, payload, "mode");
    }

    private WebSocket requireConnectedSocket(WebSocketConnection connection, String operation) {
        if (connection == null) {
            throw new IllegalStateException("Cannot send " + operation + ": WebSocketConnection is null");
        }
        WebSocket socket = connection.getSocket();
        var transport = transports.get(connection.getConnectionId());
        if (socket == null || connection.getState() != ConnectionState.CONNECTED || socket.isOutputClosed()
                || transport == null || !usable(transport)) {
            throw new IllegalStateException(
                    "Cannot send " + operation + ": Socket [" + connection.getConnectionId() + "] is not CONNECTED"
            );
        }
        return socket;
    }

    private void dispatchTextSync(WebSocketConnection connection, String payload, String operation) {
        if (connection == null) throw new IllegalStateException("Cannot send " + operation + " without a connection");
        CompletableFuture<WebSocket> sent;
        synchronized (connection) {
            var socket = requireConnectedSocket(connection, operation);
            log.debug("Dispatching {} on [{}]: {}", operation, connection.getConnectionId(), payload);
            sent = socket.sendText(payload, true);
        }
        try {
            sent.get(5, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while transmitting " + operation + " on [" + connection.getConnectionId() + "]");
        } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException failure) {
            throw new IllegalStateException(
                    "Failed to transmit " + operation + " frame over socket [" + connection.getConnectionId() + "]"
            );
        }
    }
}
