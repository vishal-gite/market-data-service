package com.marketdata.connectivity.manager;

import com.marketdata.connectivity.ownership.LiveGatewayOwnership;

import com.marketdata.connectivity.session.BrokerSessionClient;
import com.marketdata.connectivity.connection.ConnectionRegistry;
import com.marketdata.connectivity.connection.ConnectionStateManager;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.health.ConnectionHealthMonitor;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.model.ConnectionState;
import com.marketdata.connectivity.reconnect.ReconnectManager;
import com.marketdata.connectivity.websocket.KiteWebSocketClient;
import com.marketdata.observability.health.WebSocketLivenessHealthIndicator;
import com.marketdata.subscription.model.SubscriptionMode;
import com.marketdata.subscription.model.SubscriptionPriority;
import com.marketdata.subscription.model.SubscriptionRecord;
import com.marketdata.subscription.model.SubscriptionStatus;
import com.marketdata.subscription.model.SubscriptionTarget;
import com.marketdata.subscription.repository.SubscriptionRepository;
import com.marketdata.subscription.selection.AdaptiveSubscriptionSelectionEngine;
import com.marketdata.subscription.selection.RestrictedLiveUniverse;
import com.marketdata.subscription.selection.SelectionRunResult;
import org.junit.jupiter.api.Test;

import java.net.http.WebSocket;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class WebSocketConnectionManagerTest {
    private static final BrokerSessionClient.Credentials SESSION =
            new BrokerSessionClient.Credentials("fixture-key", "synthetic-test-token", 1, UUID.randomUUID());

    @Test
    void startsConnectionWhenPollingDiscoversCommittedGeneration() {
        KiteWebSocketClient client = mock(KiteWebSocketClient.class);
        ConnectionRegistry registry = new ConnectionRegistry();
        ConnectionStateManager stateManager = mock(ConnectionStateManager.class);
        BrokerSessionClient authService = mock(BrokerSessionClient.class);
        SubscriptionRepository repository = mock(SubscriptionRepository.class);
        WebSocketLivenessHealthIndicator livenessHealthIndicator = mock(WebSocketLivenessHealthIndicator.class);
        when(authService.current()).thenReturn(Optional.empty());

        WebSocketConnectionManagerImpl manager = new WebSocketConnectionManagerImpl(
                client, registry, stateManager, mock(ReconnectManager.class),
                mock(ConnectionHealthMonitor.class), authService, repository,
                livenessHealthIndicator, owner()
        );
        WebSocketConnection connection = registry.getPrimary();

        manager.startPrimaryConnection().join();
        verify(client, never()).connect(any(), any());

        when(authService.current()).thenReturn(Optional.of(SESSION));
        when(authService.isUsable(SESSION.generation())).thenReturn(true);
        when(authService.claimSockets(1)).thenReturn(true);
        doAnswer(invocation -> {
            WebSocketConnection connecting = invocation.getArgument(0);
            connecting.setSocket(mock(WebSocket.class));
            connecting.setState(ConnectionState.CONNECTED);
            return CompletableFuture.completedFuture(null);
        }).when(client).connect(eq(connection), eq(SESSION));
        when(repository.findAllActive()).thenReturn(List.of());
        when(repository.findByStatus(any())).thenReturn(List.of());

        manager.reconcileBrokerSession();

        verify(client).connect(connection, SESSION);
        assertEquals(ConnectionState.CONNECTED, connection.getState());
        verify(livenessHealthIndicator).updateConnectionState(true);
    }

    @Test
    void replaysActivePendingAndDispatchedSubscriptionsAfterConnectionIsConnected() {
        KiteWebSocketClient client = mock(KiteWebSocketClient.class);
        ConnectionRegistry registry = new ConnectionRegistry();
        ConnectionStateManager stateManager = mock(ConnectionStateManager.class);
        SubscriptionRepository repository = mock(SubscriptionRepository.class);
        WebSocketConnection connection = registry.getPrimary();
        connection.setSocket(mock(WebSocket.class));
        connection.setState(ConnectionState.CONNECTED);

        SubscriptionRecord active = record(SubscriptionStatus.ACTIVE, 11L, SubscriptionMode.FULL);
        SubscriptionRecord pending = record(SubscriptionStatus.PENDING_ADD, 12L, SubscriptionMode.QUOTE);
        SubscriptionRecord dispatched = record(SubscriptionStatus.DISPATCHED, 13L, SubscriptionMode.LTP);
        when(repository.findAllActive()).thenReturn(List.of(active));
        when(repository.findByStatus(SubscriptionStatus.PENDING_ADD)).thenReturn(List.of(pending));
        when(repository.findByStatus(SubscriptionStatus.DISPATCHED)).thenReturn(List.of(dispatched));

        WebSocketConnectionManagerImpl manager = new WebSocketConnectionManagerImpl(
                client, registry, stateManager, mock(ReconnectManager.class),
                mock(ConnectionHealthMonitor.class), mock(BrokerSessionClient.class), repository,
                mock(WebSocketLivenessHealthIndicator.class), owner()
        );

        manager.replayActiveSubscriptions(connection.getConnectionId());

        verify(client).sendSubscribe(connection, List.of(11L, 12L, 13L));
        verify(client).sendSetMode(connection, "FULL", List.of(11L));
        verify(client).sendSetMode(connection, "QUOTE", List.of(12L));
        verify(client).sendSetMode(connection, "LTP", List.of(13L));
        verify(repository).updateStatusBatch(
                Set.of(11L, 12L, 13L),
                SubscriptionStatus.DISPATCHED,
                "Re-dispatched on reconnect to WS_CONN_0"
        );
    }

    @Test
    void restrictedReconnectReplaysOnlyFreshlySelectedContractIdentitiesAndModes() {
        var client = mock(KiteWebSocketClient.class);
        var registry = new ConnectionRegistry();
        var repository = mock(SubscriptionRepository.class);
        var connection = registry.getPrimary();
        connection.setSocket(mock(WebSocket.class));
        connection.setState(ConnectionState.CONNECTED);
        var scope = mock(RestrictedLiveUniverse.class);
        var selector = mock(AdaptiveSubscriptionSelectionEngine.class);
        var selection = mock(SelectionRunResult.class);
        when(scope.enabled()).thenReturn(true);
        var nifty = new SubscriptionTarget(41, "NIFTY 50", "NSE", SubscriptionMode.QUOTE,
                SubscriptionPriority.CRITICAL_SPOT, "fixture");
        var reassigned = new SubscriptionTarget(44, "NIFTY-REASSIGNED", "NFO", SubscriptionMode.FULL,
                SubscriptionPriority.CRITICAL_SPOT, "fixture");
        when(selector.evaluate()).thenReturn(selection);
        when(selection.targets()).thenReturn(Set.of(nifty, reassigned));
        when(repository.findByStatus(SubscriptionStatus.PENDING_ADD)).thenReturn(List.of(
                SubscriptionRecord.createInitial(nifty, "WS_CONN_0"),
                SubscriptionRecord.createInitial(bank(42), "WS_CONN_0"),
                SubscriptionRecord.createInitial(bank(43), "WS_CONN_0"),
                SubscriptionRecord.createInitial(bank(44), "WS_CONN_0")));

        var manager = new WebSocketConnectionManagerImpl(client, registry, mock(ConnectionStateManager.class),
                mock(ReconnectManager.class), mock(ConnectionHealthMonitor.class), mock(BrokerSessionClient.class),
                repository, mock(WebSocketLivenessHealthIndicator.class), owner(), scope, selector);
        manager.replayActiveSubscriptions(connection.getConnectionId());

        verify(client).sendSubscribe(connection, List.of(41L));
        verify(client).sendSetMode(connection, "QUOTE", List.of(41L));
        verify(client, org.mockito.Mockito.times(1)).sendSubscribe(eq(connection), any());
        verify(repository).resetForReconnect("WS_CONN_0");
        verify(repository).updateModeBatch(Set.of(41L), SubscriptionMode.QUOTE);
        verify(repository).updateStatusBatch(Set.of(41L), SubscriptionStatus.DISPATCHED,
                "Re-dispatched on replacement socket WS_CONN_0");
    }

    @Test
    void coldReconnectRestoresSavedStatesOnceAndRecordsOnlyFreshSocketObservations() throws Exception {
        try (var pg = io.zonky.test.db.postgres.embedded.EmbeddedPostgres.builder().start()) {
            var ds = pg.getPostgresDatabase();
            var jdbc = new org.springframework.jdbc.core.JdbcTemplate(ds);
            // Minimal prerequisite tables. The subscription schema itself uses the applied migrations.
            jdbc.execute("CREATE TABLE special_trading_sessions (pre_open_start TIME, reason TEXT)");
            jdbc.execute("CREATE TABLE instrument_master_versions (version_id UUID PRIMARY KEY)");
            new org.springframework.jdbc.datasource.init.ResourceDatabasePopulator(
                    new org.springframework.core.io.ClassPathResource("db/migration/V4__auth_subscriptions_and_calendar.sql"),
                    new org.springframework.core.io.ClassPathResource("db/migration/V8__adaptive_subscription_selection.sql"))
                    .execute(ds);
            var repository = new com.marketdata.subscription.repository.JdbcSubscriptionRepository(
                    new org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate(ds));
            var registry = new ConnectionRegistry();
            var connection = registry.getPrimary();
            var socket = mock(WebSocket.class);
            when(socket.sendText(any(), eq(true))).thenReturn(CompletableFuture.completedFuture(socket));
            var http = mock(java.net.http.HttpClient.class);
            var builder = mock(WebSocket.Builder.class, org.mockito.Mockito.RETURNS_SELF);
            when(http.newWebSocketBuilder()).thenReturn(builder);
            when(builder.buildAsync(any(), any())).thenReturn(CompletableFuture.completedFuture(socket));
            var sessions = mock(BrokerSessionClient.class);
            when(sessions.isUsable(SESSION.generation())).thenReturn(true);
            when(sessions.claimSockets(1)).thenReturn(true);
            var socketState = new ConnectionStateManager(mock(org.springframework.context.ApplicationEventPublisher.class));
            var application = mock(com.marketdata.config.application.ApplicationProperties.class,
                    org.mockito.Mockito.RETURNS_DEEP_STUBS);
            when(application.provider().kite().maxTokensPerConnection()).thenReturn(48);
            when(application.provider().kite().maxWebsocketConnections()).thenReturn(1);
            var client = new com.marketdata.connectivity.websocket.JavaNetKiteWebSocketClient(
                    http, null, null, socketState, null, null, null,
                    new com.marketdata.connectivity.session.BrokerSessionProperties(null, "", "", "", "", "", true,
                            java.time.Duration.ofSeconds(2), java.time.Duration.ofSeconds(2),
                            java.time.Duration.ofMinutes(1), java.time.Duration.ofSeconds(30),
                            java.time.Duration.ZERO, java.time.Duration.ofSeconds(2)),
                    sessions, owner(), "ws://127.0.0.1:8099", java.time.Duration.ofSeconds(10));
            client.connect(connection, SESSION).join();
            var scope = mock(RestrictedLiveUniverse.class);
            when(scope.enabled()).thenReturn(true);
            var selector = mock(AdaptiveSubscriptionSelectionEngine.class);
            var cold = mock(SelectionRunResult.class);
            var warmed = mock(SelectionRunResult.class);
            var primary = new SubscriptionTarget(61, "NIFTY 50", "NSE", SubscriptionMode.FULL,
                    SubscriptionPriority.CRITICAL_SPOT, "fixture");
            var active = niftyOption(101);
            var pending = niftyOption(102);
            var dispatched = niftyOption(103);
            when(cold.targets()).thenReturn(Set.of(primary));
            when(warmed.targets()).thenReturn(Set.of(primary, active, pending, dispatched));
            when(warmed.decisions()).thenReturn(List.of());
            when(selector.evaluate()).thenReturn(cold, warmed);
            var live = owner();
            var manager = new WebSocketConnectionManagerImpl(client, registry, mock(ConnectionStateManager.class),
                    mock(ReconnectManager.class), mock(ConnectionHealthMonitor.class), mock(BrokerSessionClient.class),
                    repository, mock(WebSocketLivenessHealthIndicator.class), live, scope, selector);
            var properties = new com.marketdata.subscription.selection.SelectionProperties();
            properties.setMode(com.marketdata.subscription.selection.SelectionMode.ADAPTIVE);
            properties.getUniverse().setRestrictLive(true);
            properties.getUniverse().setDeploymentPolicy(
                    com.marketdata.subscription.selection.SelectionProperties.DeploymentPolicy.SINGLE_UNDERLYING);
            var service = new com.marketdata.subscription.service.SubscriptionServiceImpl(
                    repository, List.of(), new com.marketdata.subscription.manager.SubscriptionReconciler(
                            new com.marketdata.subscription.manager.SubscriptionModeResolver()),
                    new com.marketdata.subscription.manager.SubscriptionCapacityManager(application),
                    manager, client, properties, selector, null, null, live);
            var id = connection.getConnectionId();
            repository.upsertBatch(List.of(
                    SubscriptionRecord.createInitial(primary, id.value()).withStatus(SubscriptionStatus.ACTIVE, null),
                    SubscriptionRecord.createInitial(active, id.value()).withMode(SubscriptionMode.QUOTE)
                            .withStatus(SubscriptionStatus.ACTIVE, null),
                    SubscriptionRecord.createInitial(pending, id.value()),
                    SubscriptionRecord.createInitial(dispatched, id.value()).withStatus(SubscriptionStatus.DISPATCHED, null),
                    SubscriptionRecord.createInitial(bank(104), id.value()).withStatus(SubscriptionStatus.ACTIVE, null)));
            repository.recordObservation(101, Instant.now(), Instant.now());

            manager.replayActiveSubscriptions(id);
            manager.replayActiveSubscriptions(id);
            verify(socket).sendText("{\"a\":\"subscribe\",\"v\":[61]}", true);
            verify(socket).sendText("{\"a\":\"mode\",\"v\":[\"full\",[61]]}", true);
            for (long token : List.of(101L, 102L, 103L)) {
                var row = repository.findByToken(token).orElseThrow();
                assertEquals(SubscriptionStatus.PENDING_ADD, row.status());
                org.junit.jupiter.api.Assertions.assertNull(row.currentMode());
                org.junit.jupiter.api.Assertions.assertNull(row.lastDataObservedAt());
            }

            service.executeReconciliation();
            service.executeReconciliation();
            var messages = org.mockito.ArgumentCaptor.forClass(CharSequence.class);
            verify(socket, org.mockito.Mockito.times(5)).sendText(messages.capture(), eq(true));
            var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
            int optionSubscribes = 0;
            for (var message : messages.getAllValues()) {
                var parsed = mapper.readTree(message.toString());
                if (!parsed.get("a").asText().equals("subscribe")) continue;
                Set<Long> tokens = new java.util.HashSet<>();
                parsed.get("v").forEach(token -> tokens.add(token.asLong()));
                if (tokens.contains(101L)) {
                    assertEquals(Set.of(101L, 102L, 103L), tokens);
                    optionSubscribes++;
                }
            }
            assertEquals(1, optionSubscribes);
            assertEquals(SubscriptionStatus.REMOVED, repository.findByToken(104).orElseThrow().status());
            for (long token : List.of(101L, 102L, 103L)) {
                assertEquals(SubscriptionStatus.DISPATCHED, repository.findByToken(token).orElseThrow().status());
                assertEquals(SubscriptionMode.FULL, repository.findByToken(token).orElseThrow().currentMode());
            }
            var fresh = Instant.now().plusMillis(1).truncatedTo(java.time.temporal.ChronoUnit.MICROS);
            var source = com.marketdata.normalization.model.TimestampSource.EXCHANGE_WIRE;
            var tick = new com.marketdata.common.models.NormalizedTick(101, fresh, java.math.BigDecimal.ONE,
                    1, 100L, null, 50L, null, null, fresh, source, null);
            var context = new com.marketdata.normalization.model.NormalizationContext(101, null,
                    com.marketdata.normalization.model.PriceScaleSpec.STANDARD_PAISE, fresh, fresh, source, 0);
            service.onNormalizedMarketEvent(new com.marketdata.normalization.model.EnrichedNormalizedEvent(
                    tick, com.marketdata.ingestion.model.RawTickType.FULL_OI, null, null, null, null, null, null, null, context));
            assertEquals(fresh, repository.findByToken(101).orElseThrow().lastDataObservedAt());
        }
    }

    private SubscriptionTarget niftyOption(long token) {
        return new SubscriptionTarget(token, "NIFTY-OPT-" + token, "NFO", SubscriptionMode.FULL,
                SubscriptionPriority.CORE_OPTION_COVERAGE, "fixture");
    }

    private SubscriptionTarget bank(long token) {
        return new SubscriptionTarget(token, "BANKNIFTY-OLD-" + token, "NFO", SubscriptionMode.FULL,
                SubscriptionPriority.CRITICAL_SPOT, "fixture");
    }

    @Test
    void schedulesReconnectWhenConnectionStateChangesToDisconnected() {
        ConnectionRegistry registry = new ConnectionRegistry();
        ReconnectManager reconnectManager = mock(ReconnectManager.class);
        WebSocketConnection connection = registry.getPrimary();
        WebSocketConnectionManagerImpl manager = new WebSocketConnectionManagerImpl(
                mock(KiteWebSocketClient.class), registry, mock(ConnectionStateManager.class),
                reconnectManager, mock(ConnectionHealthMonitor.class), mock(BrokerSessionClient.class),
                mock(SubscriptionRepository.class), mock(WebSocketLivenessHealthIndicator.class), owner()
        );

        manager.onConnectionStateChanged(new ConnectionStateManager.ConnectionStateChangedEvent(
                connection.getConnectionId(), ConnectionState.CONNECTED, ConnectionState.DISCONNECTED, Instant.now()
        ));

        verify(reconnectManager).scheduleReconnect(
                eq(connection),
                org.mockito.ArgumentMatchers.<Consumer<WebSocketConnection>>any()
        );
    }

    private static SubscriptionRecord record(SubscriptionStatus status, long token, SubscriptionMode mode) {
        return new SubscriptionRecord(
                UUID.randomUUID(), token, "TEST" + token, "NSE", mode, status,
                SubscriptionPriority.CRITICAL_SPOT, "WS_CONN_0", "test",
                Instant.EPOCH, Instant.EPOCH, null
        );
    }
    @Test
    void concurrentStartRequestsShareOneHandshake() {
        var client = mock(KiteWebSocketClient.class);
        var registry = new ConnectionRegistry();
        var authService = mock(BrokerSessionClient.class);
        var handshake = new CompletableFuture<Void>();
        when(authService.current()).thenReturn(Optional.of(SESSION));
        when(authService.isUsable(SESSION.generation())).thenReturn(true);
        when(authService.claimSockets(1)).thenReturn(true);
        when(client.connect(any(), any())).thenReturn(handshake);
        var manager = new WebSocketConnectionManagerImpl(client, registry, mock(ConnectionStateManager.class),
                mock(ReconnectManager.class), mock(ConnectionHealthMonitor.class), authService,
                mock(SubscriptionRepository.class), mock(WebSocketLivenessHealthIndicator.class), owner());

        var first = manager.startPrimaryConnection();
        var second = manager.startPrimaryConnection();
        verify(client).connect(registry.getPrimary(), SESSION);
        handshake.complete(null);
        CompletableFuture.allOf(first, second).join();
    }

    @Test
    void historicalWorkerNeverReadsLiveTokenOrReplaysSubscriptions() {
        var client = mock(KiteWebSocketClient.class);
        var registry = new ConnectionRegistry();
        var authService = mock(BrokerSessionClient.class);
        var subscriptions = mock(SubscriptionRepository.class);
        var manager = new WebSocketConnectionManagerImpl(client, registry, mock(ConnectionStateManager.class),
                mock(ReconnectManager.class), mock(ConnectionHealthMonitor.class), authService,
                subscriptions, mock(WebSocketLivenessHealthIndicator.class), mock(LiveGatewayOwnership.class));

        manager.init();
        manager.reconcileBrokerSession();
        manager.replayActiveSubscriptions(registry.getPrimary().getConnectionId());
        verifyNoInteractions(client, authService, subscriptions);
    }

    private LiveGatewayOwnership owner() {
        LiveGatewayOwnership ownership = mock(LiveGatewayOwnership.class);
        when(ownership.acceptsLiveWork()).thenReturn(true);
        return ownership;
    }
}
