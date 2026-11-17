package com.marketdata.connectivity.manager;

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
                livenessHealthIndicator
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
                mock(WebSocketLivenessHealthIndicator.class)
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
    void schedulesReconnectWhenConnectionStateChangesToDisconnected() {
        ConnectionRegistry registry = new ConnectionRegistry();
        ReconnectManager reconnectManager = mock(ReconnectManager.class);
        WebSocketConnection connection = registry.getPrimary();
        WebSocketConnectionManagerImpl manager = new WebSocketConnectionManagerImpl(
                mock(KiteWebSocketClient.class), registry, mock(ConnectionStateManager.class),
                reconnectManager, mock(ConnectionHealthMonitor.class), mock(KiteAuthService.class),
                mock(SubscriptionRepository.class), mock(WebSocketLivenessHealthIndicator.class)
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
}
