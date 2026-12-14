package com.marketdata.connectivity.manager;

import com.marketdata.connectivity.ownership.LiveGatewayOwnership;

import com.marketdata.auth.event.KiteSessionAuthenticatedEvent;
import com.marketdata.auth.service.KiteAuthService;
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

    @Test
    void startsConnectionWhenAuthenticatedSessionEventArrives() {
        KiteWebSocketClient client = mock(KiteWebSocketClient.class);
        ConnectionRegistry registry = new ConnectionRegistry();
        ConnectionStateManager stateManager = mock(ConnectionStateManager.class);
        KiteAuthService authService = mock(KiteAuthService.class);
        SubscriptionRepository repository = mock(SubscriptionRepository.class);
        WebSocketLivenessHealthIndicator livenessHealthIndicator = mock(WebSocketLivenessHealthIndicator.class);
        when(authService.getValidDecryptedAccessToken()).thenReturn(Optional.empty());

        WebSocketConnectionManagerImpl manager = new WebSocketConnectionManagerImpl(
                client, registry, stateManager, mock(ReconnectManager.class),
                mock(ConnectionHealthMonitor.class), authService, repository,
                livenessHealthIndicator, owner()
        );
        WebSocketConnection connection = registry.getPrimary();

        manager.startPrimaryConnection().join();
        verify(client, never()).connect(any(), anyString());

        when(authService.getValidDecryptedAccessToken()).thenReturn(Optional.of("synthetic-test-token"));
        doAnswer(invocation -> {
            WebSocketConnection connecting = invocation.getArgument(0);
            connecting.setSocket(mock(WebSocket.class));
            connecting.setState(ConnectionState.CONNECTED);
            return CompletableFuture.completedFuture(null);
        }).when(client).connect(eq(connection), eq("synthetic-test-token"));
        when(repository.findAllActive()).thenReturn(List.of());
        when(repository.findByStatus(any())).thenReturn(List.of());

        manager.onKiteSessionAuthenticated(new KiteSessionAuthenticatedEvent());

        verify(client).connect(connection, "synthetic-test-token");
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
                mock(ConnectionHealthMonitor.class), mock(KiteAuthService.class), repository,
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
        when(repository.findAllActive()).thenReturn(List.of(
                SubscriptionRecord.createInitial(nifty, "WS_CONN_0").withStatus(SubscriptionStatus.ACTIVE, null),
                SubscriptionRecord.createInitial(bank(42), "WS_CONN_0").withStatus(SubscriptionStatus.ACTIVE, null)));
        when(repository.findByStatus(SubscriptionStatus.PENDING_ADD)).thenReturn(List.of(
                SubscriptionRecord.createInitial(bank(43), "WS_CONN_0")));
        when(repository.findByStatus(SubscriptionStatus.DISPATCHED)).thenReturn(List.of(
                SubscriptionRecord.createInitial(bank(44), "WS_CONN_0").withStatus(SubscriptionStatus.DISPATCHED, null)));

        var manager = new WebSocketConnectionManagerImpl(client, registry, mock(ConnectionStateManager.class),
                mock(ReconnectManager.class), mock(ConnectionHealthMonitor.class), mock(KiteAuthService.class),
                repository, mock(WebSocketLivenessHealthIndicator.class), owner(), scope, selector);
        manager.replayActiveSubscriptions(connection.getConnectionId());

        verify(client).sendSubscribe(connection, List.of(41L));
        verify(client).sendSetMode(connection, "QUOTE", List.of(41L));
        verify(client, org.mockito.Mockito.times(1)).sendSubscribe(eq(connection), any());
        verify(repository).updateStatusBatch(Set.of(41L), SubscriptionStatus.DISPATCHED,
                "Re-dispatched on reconnect to WS_CONN_0");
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
                reconnectManager, mock(ConnectionHealthMonitor.class), mock(KiteAuthService.class),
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
        var authService = mock(KiteAuthService.class);
        var handshake = new CompletableFuture<Void>();
        when(authService.getValidDecryptedAccessToken()).thenReturn(Optional.of("synthetic-test-token"));
        when(client.connect(any(), anyString())).thenReturn(handshake);
        var manager = new WebSocketConnectionManagerImpl(client, registry, mock(ConnectionStateManager.class),
                mock(ReconnectManager.class), mock(ConnectionHealthMonitor.class), authService,
                mock(SubscriptionRepository.class), mock(WebSocketLivenessHealthIndicator.class), owner());

        var first = manager.startPrimaryConnection();
        var second = manager.startPrimaryConnection();
        verify(client).connect(registry.getPrimary(), "synthetic-test-token");
        handshake.complete(null);
        CompletableFuture.allOf(first, second).join();
    }

    @Test
    void historicalWorkerNeverReadsLiveTokenOrReplaysSubscriptions() {
        var client = mock(KiteWebSocketClient.class);
        var registry = new ConnectionRegistry();
        var authService = mock(KiteAuthService.class);
        var subscriptions = mock(SubscriptionRepository.class);
        var manager = new WebSocketConnectionManagerImpl(client, registry, mock(ConnectionStateManager.class),
                mock(ReconnectManager.class), mock(ConnectionHealthMonitor.class), authService,
                subscriptions, mock(WebSocketLivenessHealthIndicator.class), mock(LiveGatewayOwnership.class));

        manager.init();
        manager.onKiteSessionAuthenticated(new KiteSessionAuthenticatedEvent());
        manager.replayActiveSubscriptions(registry.getPrimary().getConnectionId());
        verifyNoInteractions(client, authService, subscriptions);
    }

    private LiveGatewayOwnership owner() {
        LiveGatewayOwnership ownership = mock(LiveGatewayOwnership.class);
        when(ownership.acceptsLiveWork()).thenReturn(true);
        return ownership;
    }
}
