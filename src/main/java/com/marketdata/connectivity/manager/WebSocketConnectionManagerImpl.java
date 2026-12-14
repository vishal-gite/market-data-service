package com.marketdata.connectivity.manager;

import com.marketdata.auth.event.KiteSessionAuthenticatedEvent;
import com.marketdata.auth.service.KiteAuthService;
import com.marketdata.connectivity.connection.ConnectionRegistry;
import com.marketdata.connectivity.connection.ConnectionStateManager;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.health.ConnectionHealthMonitor;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.model.ConnectionState;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.connectivity.reconnect.ReconnectManager;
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
    private final KiteAuthService authService;
    private final SubscriptionRepository subscriptionRepository;
    private final WebSocketLivenessHealthIndicator livenessHealthIndicator;
    private final LiveGatewayOwnership ownership;
    private final RestrictedLiveUniverse restricted;
    private final AdaptiveSubscriptionSelectionEngine adaptive;
    private final Map<ConnectionIdentifier, CompletableFuture<Void>> connecting = new ConcurrentHashMap<>();

    public WebSocketConnectionManagerImpl(
            KiteWebSocketClient webSocketClient,
            ConnectionRegistry registry,
            ConnectionStateManager stateManager,
            ReconnectManager reconnectManager,
            ConnectionHealthMonitor healthMonitor,
            KiteAuthService authService,
            SubscriptionRepository subscriptionRepository,
            WebSocketLivenessHealthIndicator livenessHealthIndicator,
            LiveGatewayOwnership ownership
    ) {
        this(webSocketClient, registry, stateManager, reconnectManager, healthMonitor, authService,
                subscriptionRepository, livenessHealthIndicator, ownership, null, null);
    }

    @Autowired
    public WebSocketConnectionManagerImpl(KiteWebSocketClient webSocketClient, ConnectionRegistry registry,
            ConnectionStateManager stateManager, ReconnectManager reconnectManager, ConnectionHealthMonitor healthMonitor,
            KiteAuthService authService, SubscriptionRepository subscriptionRepository,
            WebSocketLivenessHealthIndicator livenessHealthIndicator, LiveGatewayOwnership ownership,
            RestrictedLiveUniverse restricted, AdaptiveSubscriptionSelectionEngine adaptive) {
        this.webSocketClient = webSocketClient;
        this.registry = registry;
        this.stateManager = stateManager;
        this.reconnectManager = reconnectManager;
        this.healthMonitor = healthMonitor;
        this.authService = authService;
        this.subscriptionRepository = subscriptionRepository;
        this.livenessHealthIndicator = livenessHealthIndicator;
        this.ownership = ownership;
        this.restricted = restricted;
        this.adaptive = adaptive;
    }

    @PostConstruct
    public void init() {
        if (!ownership.acceptsLiveWork()) return;
        log.info("Bootstrapping WebSocket Connection Manager...");
        startPrimaryConnection().whenComplete((res, ex) -> {
            if (ex != null) {
                log.warn("Initial connection attempt failed. Scheduled reconnect loop will handle recovery.");
            }
        });
    }

    @Override
    public CompletableFuture<Void> startPrimaryConnection() {
        if (!ownership.acceptsLiveWork()) return CompletableFuture.completedFuture(null);
        Optional<String> tokenOpt = authService.getValidDecryptedAccessToken();

        if (tokenOpt.isEmpty()) {
            log.error("CANNOT START WEBSOCKET CONNECTIONS: No valid Kite access token found. Awaiting user login callback.");
            registry.getAll().forEach(conn ->
                    stateManager.transitionState(conn, ConnectionState.SUSPENDED, "No active access token"));
            return CompletableFuture.completedFuture(null);
        }

        List<CompletableFuture<Void>> connections = registry.getAll().stream()
                .map(connection -> connectConnection(connection, tokenOpt.get()))
                .toList();
        return CompletableFuture.allOf(connections.toArray(new CompletableFuture[0]));
    }

    @Override
    public Optional<WebSocketConnection> getConnection(ConnectionIdentifier id) {
        if (id == null) {
            return Optional.empty();
        }
        return registry.get(id);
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
            WebSocketConnection conn = registry.get(event.connectionId()).orElse(null);
            if (conn != null) {
                reconnectManager.scheduleReconnect(conn, this::executeReconnect);
            }
        }
    }

    @EventListener
    public void onKiteSessionAuthenticated(KiteSessionAuthenticatedEvent event) {
        log.info("Kite session persisted; starting primary WebSocket connection.");
        startPrimaryConnection();
    }

    private void executeReconnect(WebSocketConnection connection) {
        if (!ownership.acceptsLiveWork()) return;
        Optional<String> tokenOpt = authService.getValidDecryptedAccessToken();
        if (tokenOpt.isEmpty()) {
            log.error("Reconnect aborted on [{}]: Access token expired or invalid", connection.getConnectionId());
            stateManager.transitionState(connection, ConnectionState.SUSPENDED, "Access token expired");
            return;
        }

        connectConnection(connection, tokenOpt.get());
    }

    private CompletableFuture<Void> connectConnection(WebSocketConnection connection, String accessToken) {
        if (!ownership.acceptsLiveWork()) return CompletableFuture.completedFuture(null);
        var connectionId = connection.getConnectionId();
        var attempt = new CompletableFuture<Void>();
        var previous = connecting.putIfAbsent(connectionId, attempt);
        if (previous != null) return previous;
        if (connection.getState() == ConnectionState.CONNECTED && connection.getSocket() != null
                && !connection.getSocket().isOutputClosed()) {
            connecting.remove(connectionId, attempt);
            attempt.complete(null);
            return attempt;
        }
        try {
            webSocketClient.connect(connection, accessToken)
                    .thenRun(() -> {
                        if (!ownership.acceptsLiveWork()) return;
                        refreshWebSocketLiveness();
                        log.info("Connection ready for [{}]. Restoring subscriptions.", connectionId);
                        replayActiveSubscriptions(connectionId);
                    })
                    .whenComplete((ignored, failure) -> {
                        connecting.remove(connectionId, attempt);
                        if (failure != null && ownership.acceptsLiveWork()) {
                            log.warn("Connection attempt failed for [{}]: {}", connectionId, failure.getMessage());
                            reconnectManager.scheduleReconnect(connection, this::executeReconnect);
                        }
                        attempt.complete(null);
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
        List<SubscriptionRecord> recordsToReplay = new ArrayList<>();
        recordsToReplay.addAll(subscriptionRepository.findAllActive());
        recordsToReplay.addAll(subscriptionRepository.findByStatus(SubscriptionStatus.PENDING_ADD));
        recordsToReplay.addAll(subscriptionRepository.findByStatus(SubscriptionStatus.DISPATCHED));
        boolean narrowed = restricted != null && restricted.enabled();
        var approved = narrowed ? adaptive.evaluate().targets().stream().collect(
                Collectors.toMap(SubscriptionTarget::instrumentToken, target -> target)) : Map.<Long, SubscriptionTarget>of();
        recordsToReplay = recordsToReplay.stream()
                .filter(record -> !narrowed || approved.containsKey(record.instrumentToken())
                        && approved.get(record.instrumentToken()).contractIdentity().equals(record.contractIdentity()))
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
                .filter(record -> narrowed || record.currentMode() != null || record.desiredMode() != null)
                .collect(Collectors.groupingBy(
                        record -> narrowed ? approved.get(record.instrumentToken()).requestedMode()
                                : record.currentMode() == null ? record.desiredMode() : record.currentMode(),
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

    @Override
    public CompletableFuture<Void> forceReconnect(ConnectionIdentifier id) {
        ownership.requireLiveWork();
        WebSocketConnection conn = getConnection(id).orElseThrow();
        log.warn("OPERATOR TRIGGER: Force reconnect requested for [{}]", id);

        Optional<String> tokenOpt = authService.getValidDecryptedAccessToken();
        if (tokenOpt.isEmpty()) {
            return CompletableFuture.failedFuture(new IllegalStateException("No valid Kite access token for reconnect"));
        }
        return webSocketClient.disconnect(conn, 1000, "Operator forced reconnect")
                .thenCompose(v -> connectConnection(conn, tokenOpt.get()));
    }

    @PreDestroy
    public void stopAllConnections() {
        String reason = "Application shutdown";
        log.info("Stopping all active WebSocket links (Reason: {})", reason);
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (WebSocketConnection conn : registry.getAll()) {
            futures.add(webSocketClient.disconnect(conn, 1000, reason));
        }
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
    }

    @Override
    public CompletableFuture<Void> stopAllConnections(String reason) {
        log.info("Stopping all active WebSocket links (Reason: {})", reason);
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (WebSocketConnection conn : registry.getAll()) {
            futures.add(webSocketClient.disconnect(conn, 1000, reason));
        }
        return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]));
    }

    @Scheduled(fixedDelayString = "${marketdata.ingestion.heartbeat-interval:2000}")
    public void runWatchdogAudit() {
        if (ownership.acceptsLiveWork()) healthMonitor.auditLiveness();
    }

    private <T> List<List<T>> chunkList(List<T> list, int chunkSize) {
        List<List<T>> chunks = new ArrayList<>();
        for (int i = 0; i < list.size(); i += chunkSize) {
            chunks.add(list.subList(i, Math.min(list.size(), i + chunkSize)));
        }
        return chunks;
    }
}