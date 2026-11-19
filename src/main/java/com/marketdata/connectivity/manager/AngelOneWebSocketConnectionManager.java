package com.marketdata.connectivity.manager;

import com.marketdata.auth.service.AngelOneAuthService;
import com.marketdata.auth.service.AngelOneSession;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.config.application.ApplicationProperties.AngelOneSubscriptionMode;
import com.marketdata.connectivity.angelone.AngelOneConnectionStateManager;
import com.marketdata.connectivity.angelone.AngelOneConnectionStateManager.AngelOneConnectionStateChangedEvent;
import com.marketdata.connectivity.angelone.AngelOneHandshakeRejectedEvent;
import com.marketdata.connectivity.angelone.AngelOneInstrumentKey;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.model.ConnectionState;
import com.marketdata.connectivity.reconnect.ReconnectManager;
import com.marketdata.connectivity.websocket.AngelOneWebSocketClient;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Connection lifecycle for the Angel One SmartAPI WebSocket Streaming 2.0 feed, modelled on
 * {@link DhanWebSocketConnectionManager} (connect, backoff reconnect via the shared
 * {@link ReconnectManager}, subscription replay after reconnect).
 *
 * <p>Why a dedicated multi-connection manager: Angel One documents up to 3 concurrent
 * WebSocket connections per client code and a quota of 1000 token subscriptions per
 * WebSocket session, so anything beyond 1000 instruments needs allocation across
 * connections. The default configuration uses a single connection; the allocation logic
 * only matters when {@code max-websocket-connections} is raised.</p>
 *
 * <p>Differences from Dhan, driven by Angel One's protocol: a session (JWT + feed token) is
 * obtained by login rather than configured; a 401 handshake ({@link AngelOneHandshakeRejectedEvent})
 * discards the cached session so the next reconnect logs in again; there is no binary
 * "feed disconnect" packet. Not a {@link WebSocketConnectionManager} implementation and kept
 * out of the Kite {@code ConnectionRegistry}, so nothing here affects the Kite path.</p>
 *
 * <p>Subscriptions are held in memory and replayed after every (re)connect. Inert unless
 * {@code marketdata.provider.angel-one.live-feed-enabled=true}.</p>
 */
@Service
public class AngelOneWebSocketConnectionManager {

    private static final Logger log = LoggerFactory.getLogger(AngelOneWebSocketConnectionManager.class);
    public static final String CONNECTION_ID_PREFIX = "ANGEL_ONE_WS_CONN_";

    private final AngelOneWebSocketClient webSocketClient;
    private final AngelOneConnectionStateManager stateManager;
    private final ReconnectManager reconnectManager;
    private final AngelOneAuthService authService;
    private final ApplicationProperties.AngelOne config;
    private final Map<ConnectionIdentifier, WebSocketConnection> connections = new LinkedHashMap<>();
    private final Map<ConnectionIdentifier, Set<AngelOneInstrumentKey>> allocations = new ConcurrentHashMap<>();
    private final Set<ConnectionIdentifier> operatorReconnects = ConcurrentHashMap.newKeySet();
    private volatile boolean shuttingDown;

    @Autowired
    public AngelOneWebSocketConnectionManager(
            AngelOneWebSocketClient webSocketClient,
            AngelOneConnectionStateManager stateManager,
            AngelOneAuthService authService,
            ApplicationProperties properties
    ) {
        this(webSocketClient, stateManager, new ReconnectManager(stateManager.delegate()), authService, properties);
    }

    AngelOneWebSocketConnectionManager(
            AngelOneWebSocketClient webSocketClient,
            AngelOneConnectionStateManager stateManager,
            ReconnectManager reconnectManager,
            AngelOneAuthService authService,
            ApplicationProperties properties
    ) {
        this.webSocketClient = webSocketClient;
        this.stateManager = stateManager;
        this.reconnectManager = reconnectManager;
        this.authService = authService;
        this.config = properties.provider().angelOne();
        int connectionCount = config.liveFeedEnabled() ? config.maxWebsocketConnections() : 0;
        for (int i = 0; i < connectionCount; i++) {
            ConnectionIdentifier id = ConnectionIdentifier.of(CONNECTION_ID_PREFIX + i);
            connections.put(id, new WebSocketConnection(id));
            allocations.put(id, Collections.synchronizedSet(new LinkedHashSet<>()));
        }
    }

    public boolean isLiveFeedEnabled() {
        return config.liveFeedEnabled();
    }

    public AngelOneSubscriptionMode subscriptionMode() {
        return AngelOneSubscriptionMode.parse(config.subscriptionMode());
    }

    @EventListener(ApplicationReadyEvent.class)
    public void onApplicationReady() {
        if (!isLiveFeedEnabled()) {
            log.info("Angel One live feed disabled (marketdata.provider.angel-one.live-feed-enabled=false); not connecting.");
            return;
        }
        // Login is a blocking REST call; keep it off the startup thread.
        Thread.ofVirtual().name("angel-one-ws-start").start(() -> {
            try {
                startConnections();
            } catch (RuntimeException e) {
                log.error("Angel One WebSocket startup failed", e);
            }
        });
    }

    public CompletableFuture<Void> startConnections() {
        if (!isLiveFeedEnabled()) {
            return CompletableFuture.completedFuture(null);
        }
        Optional<AngelOneSession> session = authService.getOrCreateSession();
        if (session.isEmpty()) {
            if (!authService.hasConfiguredCredentials() || authService.credentialsRejected()) {
                log.error("CANNOT START ANGEL ONE WEBSOCKET CONNECTIONS: credentials missing, malformed or rejected.");
                connections.values().forEach(conn ->
                        stateManager.transitionState(conn, ConnectionState.SUSPENDED, "No usable Angel One credentials"));
            } else {
                log.error("Angel One login failed; connections will retry with backoff.");
                connections.values().forEach(conn ->
                        stateManager.transitionState(conn, ConnectionState.FAILED, "Angel One login failed"));
            }
            return CompletableFuture.completedFuture(null);
        }
        List<CompletableFuture<Void>> futures = connections.values().stream()
                .map(conn -> connectConnection(conn, session.get()))
                .toList();
        return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]));
    }

    public List<WebSocketConnection> getConnections() {
        return List.copyOf(connections.values());
    }

    public Optional<WebSocketConnection> getConnection(ConnectionIdentifier id) {
        return id == null ? Optional.empty() : Optional.ofNullable(connections.get(id));
    }

    public Optional<WebSocketConnection> getPrimaryConnection() {
        return connections.values().stream().findFirst();
    }

    /** Instruments currently allocated to {@code id} (snapshot). */
    public Set<AngelOneInstrumentKey> allocatedInstruments(ConnectionIdentifier id) {
        Set<AngelOneInstrumentKey> set = allocations.get(id);
        if (set == null) {
            return Set.of();
        }
        synchronized (set) {
            return Set.copyOf(set);
        }
    }

    /**
     * Allocates the instruments to connections with spare capacity and sends the subscribe
     * request on every allocated connection that is currently CONNECTED (the rest are sent on
     * connect/replay). One subscription mode is used for all instruments, so each token counts
     * once against Angel One's per-session quota of 1000 token-mode subscriptions.
     *
     * @throws IllegalStateException if the configured connection/token capacity is exhausted
     */
    public synchronized void subscribe(Collection<AngelOneInstrumentKey> instruments) {
        Map<ConnectionIdentifier, List<AngelOneInstrumentKey>> newlyAllocated = new LinkedHashMap<>();
        List<AngelOneInstrumentKey> pending = new LinkedHashSet<>(instruments).stream().filter(key -> !isAllocated(key)).toList();
        long freeCapacity = allocations.values().stream()
                .mapToLong(set -> config.maxTokensPerConnection() - set.size())
                .sum();
        if (pending.size() > freeCapacity) {
            throw new IllegalStateException("Angel One subscription capacity exhausted: " + pending.size()
                    + " new instruments requested, " + freeCapacity + " free (" + connections.size()
                    + " connections x " + config.maxTokensPerConnection() + " tokens)");
        }
        for (AngelOneInstrumentKey key : pending) {
            ConnectionIdentifier target = connections.keySet().stream()
                    .filter(id -> allocations.get(id).size() < config.maxTokensPerConnection())
                    .findFirst()
                    .orElseThrow();
            allocations.get(target).add(key);
            newlyAllocated.computeIfAbsent(target, ignored -> new ArrayList<>()).add(key);
        }
        newlyAllocated.forEach((id, keys) -> {
            WebSocketConnection connection = connections.get(id);
            if (connection.getState() == ConnectionState.CONNECTED) {
                webSocketClient.sendSubscribe(connection, subscriptionMode(), keys);
            }
        });
    }

    public synchronized void unsubscribe(Collection<AngelOneInstrumentKey> instruments) {
        for (Map.Entry<ConnectionIdentifier, Set<AngelOneInstrumentKey>> entry : allocations.entrySet()) {
            List<AngelOneInstrumentKey> removed = instruments.stream().filter(entry.getValue()::remove).toList();
            WebSocketConnection connection = connections.get(entry.getKey());
            if (!removed.isEmpty() && connection.getState() == ConnectionState.CONNECTED) {
                webSocketClient.sendUnsubscribe(connection, subscriptionMode(), removed);
            }
        }
    }

    private boolean isAllocated(AngelOneInstrumentKey key) {
        return allocations.values().stream().anyMatch(set -> set.contains(key));
    }

    @EventListener
    public void onConnectionStateChanged(AngelOneConnectionStateChangedEvent event) {
        ConnectionIdentifier id = event.change().connectionId();
        WebSocketConnection connection = connections.get(id);
        ConnectionState newState = event.change().newState();
        if (connection == null || shuttingDown || operatorReconnects.contains(id)
                || (newState != ConnectionState.DISCONNECTED && newState != ConnectionState.FAILED)) {
            return;
        }
        reconnectManager.scheduleReconnect(connection, this::executeReconnect);
    }

    /** A 401 upgrade means the JWT/feed token is no longer accepted: force a fresh login on reconnect. */
    @EventListener
    public void onHandshakeRejected(AngelOneHandshakeRejectedEvent event) {
        if (!connections.containsKey(event.connectionId())) {
            return;
        }
        log.error("Angel One rejected the WebSocket handshake on [{}] (HTTP {}: '{}'); discarding the session",
                event.connectionId(), event.statusCode(), event.errorMessage());
        authService.invalidateSession();
    }

    private void executeReconnect(WebSocketConnection connection) {
        if (shuttingDown) {
            return;
        }
        Optional<AngelOneSession> session = authService.getOrCreateSession();
        if (session.isPresent()) {
            connectConnection(connection, session.get());
            return;
        }
        if (!authService.hasConfiguredCredentials() || authService.credentialsRejected()) {
            log.error("Angel One reconnect aborted on [{}]: credentials unusable", connection.getConnectionId());
            stateManager.transitionState(connection, ConnectionState.SUSPENDED, "Angel One credentials unusable");
        } else {
            // Transient login failure (network/5xx/cooldown): FAILED re-enters the backoff loop.
            stateManager.transitionState(connection, ConnectionState.FAILED, "Angel One login unavailable");
        }
    }

    private CompletableFuture<Void> connectConnection(WebSocketConnection connection, AngelOneSession session) {
        // A handshake failure transitions the connection to FAILED inside the client, and
        // onConnectionStateChanged schedules the reconnect from that event.
        return webSocketClient.connect(connection, session, authService.apiKey(), authService.clientCode())
                .thenRun(() -> {
                    log.info("Angel One connection [{}] established. Restoring subscriptions...", connection.getConnectionId());
                    replaySubscriptions(connection.getConnectionId());
                })
                .exceptionally(ex -> {
                    log.warn("Angel One connection attempt failed for [{}]: {}", connection.getConnectionId(), ex.getMessage());
                    return null;
                });
    }

    public void replaySubscriptions(ConnectionIdentifier id) {
        WebSocketConnection connection = connections.get(id);
        Set<AngelOneInstrumentKey> keys = allocatedInstruments(id);
        if (connection == null || keys.isEmpty()) {
            return;
        }
        if (connection.getSocket() == null || connection.getState() != ConnectionState.CONNECTED) {
            log.warn("Cannot replay Angel One subscriptions on [{}]: socket is not CONNECTED", id);
            return;
        }
        log.info("REPLAYING {} Angel One subscriptions on [{}]", keys.size(), id);
        webSocketClient.sendSubscribe(connection, subscriptionMode(), keys);
    }

    public CompletableFuture<Void> forceReconnect(ConnectionIdentifier id) {
        WebSocketConnection connection = getConnection(id).orElseThrow();
        Optional<AngelOneSession> session = authService.getOrCreateSession();
        if (session.isEmpty()) {
            return CompletableFuture.failedFuture(new IllegalStateException("No usable Angel One session for reconnect"));
        }
        operatorReconnects.add(id);
        return webSocketClient.disconnect(connection, 1000, "Operator forced reconnect")
                .whenComplete((ignored, error) -> operatorReconnects.remove(id))
                .thenCompose(v -> connectConnection(connection, session.get()));
    }

    @PreDestroy
    public void stopAllConnections() {
        shuttingDown = true;
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (WebSocketConnection connection : connections.values()) {
            futures.add(webSocketClient.disconnect(connection, 1000, "Application shutdown")
                    .exceptionally(ex -> null));
        }
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
    }
}
