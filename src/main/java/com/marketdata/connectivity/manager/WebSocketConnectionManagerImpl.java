package com.marketdata.connectivity.manager;

import com.marketdata.connectivity.connection.ConnectionRegistry;
import com.marketdata.connectivity.connection.ConnectionStateManager;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.health.ConnectionHealthMonitor;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.model.ConnectionState;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.connectivity.reconnect.ReconnectManager;
import com.marketdata.connectivity.session.BrokerSessionClient;
import com.marketdata.connectivity.session.BrokerSessionClient.Credentials;
import com.marketdata.connectivity.websocket.KiteWebSocketClient;
import com.marketdata.observability.health.WebSocketLivenessHealthIndicator;
import com.marketdata.subscription.model.SubscriptionMode;
import com.marketdata.subscription.model.SubscriptionRecord;
import com.marketdata.subscription.model.SubscriptionStatus;
import com.marketdata.subscription.repository.SubscriptionRepository;
import com.marketdata.subscription.selection.AdaptiveSubscriptionSelectionEngine;
import com.marketdata.subscription.selection.RestrictedLiveUniverse;
import com.marketdata.subscription.model.SubscriptionTarget;
import org.springframework.beans.factory.annotation.Autowired;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.net.http.WebSocket;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

@Service
public class WebSocketConnectionManagerImpl implements WebSocketConnectionManager {

    private static final Logger log = LoggerFactory.getLogger(WebSocketConnectionManagerImpl.class);

    private final KiteWebSocketClient webSocketClient;
    private final ConnectionRegistry registry;
    private final ConnectionStateManager stateManager;
    private final ReconnectManager reconnectManager;
    private final ConnectionHealthMonitor healthMonitor;
    private final BrokerSessionClient sessions;
    private final SubscriptionRepository subscriptionRepository;
    private final WebSocketLivenessHealthIndicator livenessHealthIndicator;
    private final LiveGatewayOwnership ownership;
    private final RestrictedLiveUniverse restricted;
    private final AdaptiveSubscriptionSelectionEngine adaptive;
    private final Map<ConnectionIdentifier, WebSocket> restoredSockets = new ConcurrentHashMap<>();
    private final Map<ConnectionIdentifier, CompletableFuture<Void>> connecting = new ConcurrentHashMap<>();
    private final Map<ConnectionIdentifier, Long> generations = new ConcurrentHashMap<>();
    private volatile long startedGeneration;
    private volatile boolean stopped;

    public WebSocketConnectionManagerImpl(
            KiteWebSocketClient webSocketClient,
            ConnectionRegistry registry,
            ConnectionStateManager stateManager,
            ReconnectManager reconnectManager,
            ConnectionHealthMonitor healthMonitor,
            BrokerSessionClient sessions,
            SubscriptionRepository subscriptionRepository,
            WebSocketLivenessHealthIndicator livenessHealthIndicator,
            LiveGatewayOwnership ownership
    ) {
        this(webSocketClient, registry, stateManager, reconnectManager, healthMonitor, sessions,
                subscriptionRepository, livenessHealthIndicator, ownership, null, null);
    }

    @Autowired
    public WebSocketConnectionManagerImpl(KiteWebSocketClient webSocketClient, ConnectionRegistry registry,
            ConnectionStateManager stateManager, ReconnectManager reconnectManager, ConnectionHealthMonitor healthMonitor,
            BrokerSessionClient sessions, SubscriptionRepository subscriptionRepository,
            WebSocketLivenessHealthIndicator livenessHealthIndicator, LiveGatewayOwnership ownership,
            RestrictedLiveUniverse restricted, AdaptiveSubscriptionSelectionEngine adaptive) {
        this.webSocketClient = webSocketClient;
        this.registry = registry;
        this.stateManager = stateManager;
        this.reconnectManager = reconnectManager;
        this.healthMonitor = healthMonitor;
        this.sessions = sessions;
        this.subscriptionRepository = subscriptionRepository;
        this.livenessHealthIndicator = livenessHealthIndicator;
        this.ownership = ownership;
        this.restricted = restricted;
        this.adaptive = adaptive;
    }

    @PostConstruct
    public void init() {
        reconcileBrokerSession();
    }

    @Override
    public CompletableFuture<Void> startPrimaryConnection() {
        if (!ownership.acceptsLiveWork()) return CompletableFuture.completedFuture(null);
        stopped = false;
        var active = sessions.current();
        if (active.isEmpty()) {
            suspendForSession();
            return CompletableFuture.completedFuture(null);
        }
        return start(active.get());
    }

    private CompletableFuture<Void> start(Credentials credentials) {
        if (!sessions.claimSockets(registry.getAll().size())) {
            return CompletableFuture.completedFuture(null);
        }
        startedGeneration = credentials.generation();
        List<CompletableFuture<Void>> connections = registry.getAll().stream()
                .map(connection -> connectConnection(connection, credentials, false))
                .toList();
        return CompletableFuture.allOf(connections.toArray(CompletableFuture[]::new));
    }

    @Override
    public Optional<WebSocketConnection> getConnection(ConnectionIdentifier id) {
        if (id == null) {
            return Optional.empty();
        }
        return registry.get(id).filter(connection -> !restrictedReplay()
                || connection.getSocket() != null && restoredSockets.get(id) == connection.getSocket());
    }

    @Override
    public Optional<WebSocketConnection> getPrimaryConnection() {
        try {
            return Optional.ofNullable(registry.getPrimary());
        } catch (Exception e) {
            return Optional.empty();
        }
    }

    @EventListener
    public void onConnectionStateChanged(ConnectionStateManager.ConnectionStateChangedEvent event) {
        if (!ownership.acceptsLiveWork()) return;
        refreshWebSocketLiveness();
        if (event.newState() == ConnectionState.DISCONNECTED || event.newState() == ConnectionState.FAILED) {
            restoredSockets.remove(event.connectionId());
            WebSocketConnection conn = registry.get(event.connectionId()).orElse(null);
            if (conn != null && !stopped && !connecting.containsKey(event.connectionId())) {
                reconnectManager.scheduleReconnect(conn, this::executeReconnect);
            }
        }
    }

    public void reconcileBrokerSession() {
        if (!ownership.acceptsLiveWork() || stopped) return;
        var active = sessions.current();
        if (active.isEmpty()) {
            suspendForSession();
            return;
        }
        long generation = active.get().generation();
        if (generation != startedGeneration || registry.getAll().stream().anyMatch(connection ->
                connection.getState() == ConnectionState.CONNECTED
                        && !Objects.equals(generations.get(connection.getConnectionId()), generation))) {
            start(active.get());
        }
    }

    private void suspendForSession() {
        startedGeneration = 0;
        for (var connection : registry.getAll()) {
            var id = connection.getConnectionId();
            var attempt = new CompletableFuture<Void>();
            if (connecting.putIfAbsent(id, attempt) != null) continue;
            var closed = generations.containsKey(id) || connection.getSocket() != null
                    ? webSocketClient.disconnect(connection, 1000, "Kite session unavailable")
                    : CompletableFuture.<Void>completedFuture(null);
            closed.whenComplete((ignored, failure) -> {
                if (failure == null) {
                    generations.remove(id);
                }
                stateManager.transitionState(connection, ConnectionState.SUSPENDED, "Waiting for usable BSS session");
                refreshWebSocketLiveness();
                connecting.remove(id, attempt);
                attempt.complete(null);
            });
        }
    }

    private void executeReconnect(WebSocketConnection connection) {
        if (!ownership.acceptsLiveWork() || stopped) return;
        var active = sessions.current();
        if (active.isEmpty()) {
            suspendForSession();
            return;
        }
        if (sessions.claimSockets(registry.getAll().size())) {
            connectConnection(connection, active.get(), false);
        }
    }

    private CompletableFuture<Void> connectConnection(WebSocketConnection connection, Credentials credentials, boolean force) {
        if (!ownership.acceptsLiveWork() || stopped) return CompletableFuture.completedFuture(null);
        var connectionId = connection.getConnectionId();
        var attempt = new CompletableFuture<Void>();
        var previous = connecting.putIfAbsent(connectionId, attempt);
        if (previous != null) return previous;
        boolean connected = connection.getState() == ConnectionState.CONNECTED && connection.getSocket() != null
                && !connection.getSocket().isOutputClosed();
        if (!force && connected && Objects.equals(generations.get(connectionId), credentials.generation())) {
            connecting.remove(connectionId, attempt);
            attempt.complete(null);
            return attempt;
        }
        try {
            var close = force || connected
                    ? webSocketClient.disconnect(connection, 1000, "Kite socket replacement")
                    : CompletableFuture.<Void>completedFuture(null);
            close.thenCompose(ignored -> {
                        if (!ownership.acceptsLiveWork() || stopped || !sessions.isUsable(credentials.generation())) {
                            return CompletableFuture.failedFuture(new IllegalStateException("Kite session unavailable"));
                        }
                        generations.put(connectionId, credentials.generation());
                        return webSocketClient.connect(connection, credentials);
                    })
                    .thenCompose(ignored -> {
                        if (!ownership.acceptsLiveWork() || stopped || !sessions.isUsable(credentials.generation())) {
                            return webSocketClient.disconnect(connection, 1000, "Kite session no longer usable");
                        }
                        refreshWebSocketLiveness();
                        log.info("Connection ready for [{}]. Restoring subscriptions.", connectionId);
                        replayActiveSubscriptions(connectionId);
                        return CompletableFuture.completedFuture(null);
                    })
                    .whenComplete((ignored, failure) -> {
                        connecting.remove(connectionId, attempt);
                        if (failure != null) {
                            if (ownership.acceptsLiveWork() && !stopped) {
                                log.warn("Connection attempt failed for [{}]", connectionId);
                                reconnectManager.scheduleReconnect(connection, this::executeReconnect);
                            }
                            attempt.completeExceptionally(new IllegalStateException("Kite socket attempt did not complete"));
                        } else {
                            attempt.complete(null);
                        }
                    });
        } catch (RuntimeException failure) {
            connecting.remove(connectionId, attempt);
            attempt.completeExceptionally(failure);
        }
        return attempt;
    }

    private void refreshWebSocketLiveness() {
        livenessHealthIndicator.updateConnectionState(registry.getAll().stream()
                .anyMatch(connection -> connection.getState() == ConnectionState.CONNECTED));
    }

    @Override
    public void replayActiveSubscriptions(ConnectionIdentifier id) {
        if (!ownership.acceptsLiveWork()) return;
        if (restrictedReplay()) {
            registry.get(id).ifPresent(this::restoreRestrictedSocket);
            return;
        }
        List<SubscriptionRecord> recordsToReplay = new ArrayList<>();
        recordsToReplay.addAll(subscriptionRepository.findAllActive());
        recordsToReplay.addAll(subscriptionRepository.findByStatus(SubscriptionStatus.PENDING_ADD));
        recordsToReplay.addAll(subscriptionRepository.findByStatus(SubscriptionStatus.DISPATCHED));
        recordsToReplay = recordsToReplay.stream()
                .filter(record -> id.value().equals(record.allocatedConnectionId()))
                .collect(Collectors.collectingAndThen(
                        Collectors.toMap(SubscriptionRecord::instrumentToken, record -> record, (left, right) -> left),
                        map -> new ArrayList<>(map.values())));
        if (recordsToReplay.isEmpty()) {
            log.info("No subscriptions registered in database to replay.");
            return;
        }

        WebSocketConnection connection = getConnection(id).orElseThrow();
        if (connection.getSocket() == null || connection.getState() != ConnectionState.CONNECTED) {
            log.warn("Cannot replay subscriptions on [{}]: socket is not CONNECTED", id);
            return;
        }

        Map<SubscriptionMode, List<Long>> modeMap = recordsToReplay.stream()
                .filter(record -> record.currentMode() != null || record.desiredMode() != null)
                .collect(Collectors.groupingBy(
                        record -> record.currentMode() == null ? record.desiredMode() : record.currentMode(),
                        Collectors.mapping(SubscriptionRecord::instrumentToken, Collectors.toList())
                ));

        log.info("REPLAYING {} SUBSCRIPTIONS on socket [{}]...", recordsToReplay.size(), id);

        List<Long> allTokens = recordsToReplay.stream().map(SubscriptionRecord::instrumentToken).toList();
        for (List<Long> batch : chunkList(allTokens, 100)) {
            webSocketClient.sendSubscribe(connection, batch);
            subscriptionRepository.updateStatusBatch(
                    new HashSet<>(batch),
                    SubscriptionStatus.DISPATCHED,
                    "Re-dispatched on reconnect to " + id.value()
            );
        }

        modeMap.forEach((mode, tokens) ->
                chunkList(tokens, 100).forEach(batch ->
                        webSocketClient.sendSetMode(connection, mode.name(), batch)
                )
        );

        log.info("Subscription restoration dispatch completed for [{}]", id);
    }

    private boolean restrictedReplay() {
        return restricted != null && restricted.enabled();
    }

    private synchronized void restoreRestrictedSocket(WebSocketConnection connection) {
        synchronized (connection) {
            var socket = connection.getSocket();
            var id = connection.getConnectionId();
            if (!ownership.acceptsLiveWork() || socket == null || socket.isOutputClosed()
                    || connection.getState() != ConnectionState.CONNECTED || restoredSockets.get(id) == socket) {
                return;
            }
            var approved = adaptive.evaluate().targets().stream().collect(
                    Collectors.toMap(SubscriptionTarget::instrumentToken, target -> target));
            subscriptionRepository.resetForReconnect(id.value());
            var groups = new EnumMap<SubscriptionMode, List<Long>>(SubscriptionMode.class);
            for (var record : subscriptionRepository.findByStatus(SubscriptionStatus.PENDING_ADD)) {
                var target = approved.get(record.instrumentToken());
                if (id.value().equals(record.allocatedConnectionId()) && target != null
                        && target.contractIdentity().equals(record.contractIdentity())) {
                    groups.computeIfAbsent(target.requestedMode(), mode -> new ArrayList<>()).add(record.instrumentToken());
                }
            }
            for (var entry : groups.entrySet()) {
                for (var batch : chunkList(entry.getValue(), 100)) {
                    if (!ownership.acceptsLiveWork() || connection.getSocket() != socket) return;
                    try {
                        webSocketClient.sendSubscribe(connection, batch);
                        webSocketClient.sendSetMode(connection, entry.getKey().name(), batch);
                        var tokens = Set.copyOf(batch);
                        subscriptionRepository.updateModeBatch(tokens, entry.getKey());
                        subscriptionRepository.updateStatusBatch(tokens, SubscriptionStatus.DISPATCHED,
                                "Re-dispatched on replacement socket " + id.value());
                    } catch (RuntimeException failure) {
                        log.warn("Restricted replay deferred on socket [{}]; reconciliation will retry", id, failure);
                    }
                }
            }
            if (connection.getSocket() == socket) restoredSockets.put(id, socket);
        }
    }

    @Override
    public CompletableFuture<Void> forceReconnect(ConnectionIdentifier id) {
        ownership.requireLiveWork();
        WebSocketConnection conn = registry.get(id).orElseThrow();
        log.warn("OPERATOR TRIGGER: Force reconnect requested for [{}]", id);

        var active = sessions.current();
        if (active.isEmpty() || !sessions.claimSockets(registry.getAll().size())) {
            return CompletableFuture.failedFuture(new IllegalStateException("Kite session or socket allocation unavailable"));
        }
        stopped = false;
        return connectConnection(conn, active.get(), true);
    }

    @PreDestroy
    public void stopAllConnections() {
        stopAllConnections("Application shutdown").exceptionally(failure -> {
            log.warn("Stopped local Kite feed with a retained socket allocation");
            return null;
        }).join();
    }

    @Override
    public CompletableFuture<Void> stopAllConnections(String reason) {
        stopped = true;
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (WebSocketConnection conn : registry.getAll()) {
            var attempt = connecting.getOrDefault(conn.getConnectionId(), CompletableFuture.completedFuture(null));
            futures.add(attempt.handle((ignored, failure) -> null)
                    .thenCompose(ignored -> webSocketClient.disconnect(conn, 1000, reason)));
        }
        return CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).thenRunAsync(sessions::releaseSockets);
    }

    @Scheduled(fixedDelayString = "${marketdata.ingestion.heartbeat-interval:2000}")
    public void runWatchdogAudit() {
        if (!ownership.acceptsLiveWork()) return;
        reconcileBrokerSession();
        healthMonitor.auditLiveness();
        if (restrictedReplay()) {
            for (var connection : registry.getAll()) {
                if (connection.getState() == ConnectionState.CONNECTED
                        && restoredSockets.get(connection.getConnectionId()) != connection.getSocket()) {
                    try {
                        restoreRestrictedSocket(connection);
                    } catch (RuntimeException failure) {
                        log.warn("Restricted socket preparation failed; watchdog will retry [{}]",
                                connection.getConnectionId(), failure);
                    }
                }
            }
        }
    }

    private <T> List<List<T>> chunkList(List<T> list, int chunkSize) {
        List<List<T>> chunks = new ArrayList<>();
        for (int i = 0; i < list.size(); i += chunkSize) {
            chunks.add(list.subList(i, Math.min(list.size(), i + chunkSize)));
        }
        return chunks;
    }
}
