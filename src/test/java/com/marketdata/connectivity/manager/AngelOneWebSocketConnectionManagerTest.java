package com.marketdata.connectivity.manager;

import com.marketdata.auth.service.AngelOneAuthService;
import com.marketdata.auth.service.AngelOneSession;
import com.marketdata.config.application.ApplicationProperties.AngelOneSubscriptionMode;
import com.marketdata.connectivity.angelone.AngelOneConnectionStateManager;
import com.marketdata.connectivity.angelone.AngelOneConnectionStateManager.AngelOneConnectionStateChangedEvent;
import com.marketdata.connectivity.angelone.AngelOneExchangeType;
import com.marketdata.connectivity.angelone.AngelOneHandshakeRejectedEvent;
import com.marketdata.connectivity.angelone.AngelOneInstrumentKey;
import com.marketdata.connectivity.angelone.AngelOneTestProperties;
import com.marketdata.connectivity.connection.ConnectionStateManager.ConnectionStateChangedEvent;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.model.ConnectionState;
import com.marketdata.connectivity.reconnect.ReconnectManager;
import com.marketdata.connectivity.websocket.AngelOneWebSocketClient;
import com.marketdata.historical.HistoricalTestProperties;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.net.http.WebSocket;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class AngelOneWebSocketConnectionManagerTest {

    private static final AngelOneSession SESSION = new AngelOneSession("jwt", "refresh", "feed",
            Instant.EPOCH, Instant.MAX);

    private final AngelOneWebSocketClient client = mock(AngelOneWebSocketClient.class);
    private final AngelOneConnectionStateManager stateManager = mock(AngelOneConnectionStateManager.class);
    private final ReconnectManager reconnectManager = mock(ReconnectManager.class);
    private final AngelOneAuthService authService = mock(AngelOneAuthService.class);

    private AngelOneWebSocketConnectionManager manager(int connections, int tokensPerConnection) {
        when(authService.apiKey()).thenReturn("test-api-key");
        when(authService.clientCode()).thenReturn("T12345");
        return new AngelOneWebSocketConnectionManager(client, stateManager, reconnectManager, authService,
                AngelOneTestProperties.with(AngelOneTestProperties.liveAngelOne(connections, tokensPerConnection, "SNAP_QUOTE")));
    }

    private static List<AngelOneInstrumentKey> keys(int count) {
        return IntStream.range(0, count)
                .mapToObj(i -> new AngelOneInstrumentKey(AngelOneExchangeType.NSE_CM, 1000 + i))
                .toList();
    }

    private static AngelOneConnectionStateChangedEvent stateEvent(ConnectionIdentifier id, ConnectionState state) {
        return new AngelOneConnectionStateChangedEvent(
                new ConnectionStateChangedEvent(id, ConnectionState.CONNECTED, state, Instant.now()));
    }

    @Test
    void createsNoConnectionsWhenLiveFeedDisabled() {
        AngelOneWebSocketConnectionManager manager = new AngelOneWebSocketConnectionManager(client, stateManager,
                reconnectManager, authService, HistoricalTestProperties.create());

        assertTrue(manager.getConnections().isEmpty());
        assertTrue(manager.getPrimaryConnection().isEmpty());
        assertFalse(manager.isLiveFeedEnabled());
        manager.onApplicationReady();
        manager.startConnections().join();
        verifyNoInteractions(client, authService);
    }

    @Test
    void createsConfiguredNumberOfAngelOneScopedConnections() {
        AngelOneWebSocketConnectionManager manager = manager(3, 10);

        assertEquals(List.of("ANGEL_ONE_WS_CONN_0", "ANGEL_ONE_WS_CONN_1", "ANGEL_ONE_WS_CONN_2"),
                manager.getConnections().stream().map(c -> c.getConnectionId().value()).toList());
        assertEquals(AngelOneSubscriptionMode.SNAP_QUOTE, manager.subscriptionMode());
    }

    @Test
    void startSuspendsConnectionsWhenCredentialsAreMissingOrRejected() {
        when(authService.getOrCreateSession()).thenReturn(Optional.empty());
        when(authService.hasConfiguredCredentials()).thenReturn(true);
        when(authService.credentialsRejected()).thenReturn(true);
        AngelOneWebSocketConnectionManager manager = manager(2, 10);

        manager.startConnections().join();

        verify(client, never()).connect(any(), any(), any(), any());
        verify(stateManager, times(2)).transitionState(any(), eq(ConnectionState.SUSPENDED), anyString());
    }

    @Test
    void transientLoginFailureMarksConnectionsFailedSoBackoffRetries() {
        when(authService.getOrCreateSession()).thenReturn(Optional.empty());
        when(authService.hasConfiguredCredentials()).thenReturn(true);
        when(authService.credentialsRejected()).thenReturn(false);
        AngelOneWebSocketConnectionManager manager = manager(1, 10);

        manager.startConnections().join();

        verify(stateManager).transitionState(any(), eq(ConnectionState.FAILED), anyString());
        verify(stateManager, never()).transitionState(any(), eq(ConnectionState.SUSPENDED), anyString());
    }

    @Test
    void startConnectsEveryConnectionWithLoginSession() {
        when(authService.getOrCreateSession()).thenReturn(Optional.of(SESSION));
        when(client.connect(any(), any(), any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        AngelOneWebSocketConnectionManager manager = manager(2, 10);

        manager.startConnections().join();

        verify(client, times(2)).connect(any(), eq(SESSION), eq("test-api-key"), eq("T12345"));
    }

    @Test
    void subscribeAllocatesFirstFitAcrossConnectionsAndSendsOnlyOnConnectedOnes() {
        AngelOneWebSocketConnectionManager manager = manager(2, 3);
        WebSocketConnection first = manager.getConnections().get(0);
        first.setState(ConnectionState.CONNECTED);
        List<AngelOneInstrumentKey> keys = keys(5);

        manager.subscribe(keys);

        assertEquals(3, manager.allocatedInstruments(first.getConnectionId()).size());
        assertEquals(2, manager.allocatedInstruments(manager.getConnections().get(1).getConnectionId()).size());
        verify(client).sendSubscribe(eq(first), eq(AngelOneSubscriptionMode.SNAP_QUOTE), eq(keys.subList(0, 3)));
        verify(client, never()).sendSubscribe(eq(manager.getConnections().get(1)), any(), any());
    }

    @Test
    void subscribeIsIdempotentAndRejectsRequestsBeyondCapacity() {
        AngelOneWebSocketConnectionManager manager = manager(1, 3);
        manager.subscribe(keys(2));
        manager.subscribe(keys(3));

        ConnectionIdentifier id = manager.getConnections().getFirst().getConnectionId();
        assertEquals(3, manager.allocatedInstruments(id).size());
        IllegalStateException error = assertThrows(IllegalStateException.class, () -> manager.subscribe(keys(4)));
        assertTrue(error.getMessage().contains("capacity exhausted"));
        assertEquals(3, manager.allocatedInstruments(id).size());
    }

    @Test
    void unsubscribeReleasesCapacityAndSendsOnConnectedConnection() {
        AngelOneWebSocketConnectionManager manager = manager(1, 3);
        WebSocketConnection connection = manager.getConnections().getFirst();
        manager.subscribe(keys(3));
        connection.setState(ConnectionState.CONNECTED);

        manager.unsubscribe(keys(1));

        assertEquals(2, manager.allocatedInstruments(connection.getConnectionId()).size());
        verify(client).sendUnsubscribe(eq(connection), eq(AngelOneSubscriptionMode.SNAP_QUOTE), eq(keys(1)));
    }

    @Test
    void disconnectSchedulesReconnectForAngelOneConnection() {
        AngelOneWebSocketConnectionManager manager = manager(1, 10);
        WebSocketConnection connection = manager.getConnections().getFirst();

        manager.onConnectionStateChanged(stateEvent(connection.getConnectionId(), ConnectionState.DISCONNECTED));

        verify(reconnectManager).scheduleReconnect(eq(connection), any());
    }

    @Test
    void ignoresStateEventsForUnknownConnectionsAndNonFailureStates() {
        AngelOneWebSocketConnectionManager manager = manager(1, 10);

        manager.onConnectionStateChanged(stateEvent(ConnectionIdentifier.of("DHAN_WS_CONN_0"), ConnectionState.FAILED));
        manager.onConnectionStateChanged(stateEvent(manager.getConnections().getFirst().getConnectionId(),
                ConnectionState.CONNECTED));

        verifyNoInteractions(reconnectManager);
    }

    @Test
    @SuppressWarnings("unchecked")
    void reconnectLogsInAgainAfterSessionInvalidationAndSuspendsOnRejectedCredentials() {
        AngelOneWebSocketConnectionManager manager = manager(1, 10);
        WebSocketConnection connection = manager.getConnections().getFirst();
        manager.onConnectionStateChanged(stateEvent(connection.getConnectionId(), ConnectionState.FAILED));
        ArgumentCaptor<Consumer<WebSocketConnection>> reconnect = ArgumentCaptor.forClass(Consumer.class);
        verify(reconnectManager).scheduleReconnect(eq(connection), reconnect.capture());

        when(authService.getOrCreateSession()).thenReturn(Optional.of(SESSION));
        when(client.connect(any(), any(), any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        reconnect.getValue().accept(connection);
        verify(client).connect(connection, SESSION, "test-api-key", "T12345");

        when(authService.getOrCreateSession()).thenReturn(Optional.empty());
        when(authService.hasConfiguredCredentials()).thenReturn(true);
        when(authService.credentialsRejected()).thenReturn(true);
        reconnect.getValue().accept(connection);
        verify(stateManager).transitionState(eq(connection), eq(ConnectionState.SUSPENDED), anyString());
    }

    @Test
    void handshakeRejectionInvalidatesSessionOnlyForOwnConnections() {
        AngelOneWebSocketConnectionManager manager = manager(1, 10);

        manager.onHandshakeRejected(new AngelOneHandshakeRejectedEvent(ConnectionIdentifier.of("OTHER"), 401, ""));
        verify(authService, never()).invalidateSession();

        manager.onHandshakeRejected(new AngelOneHandshakeRejectedEvent(
                manager.getConnections().getFirst().getConnectionId(), 401, "Invalid Token"));
        verify(authService).invalidateSession();
    }

    @Test
    @SuppressWarnings("unchecked")
    void replayResubscribesAllAllocatedInstrumentsOnceConnected() {
        AngelOneWebSocketConnectionManager manager = manager(1, 10);
        WebSocketConnection connection = manager.getConnections().getFirst();
        manager.subscribe(keys(4));

        manager.replaySubscriptions(connection.getConnectionId());
        verify(client, never()).sendSubscribe(any(), any(), any());

        connection.setSocket(mock(WebSocket.class));
        connection.setState(ConnectionState.CONNECTED);
        manager.replaySubscriptions(connection.getConnectionId());

        ArgumentCaptor<Collection> captor = ArgumentCaptor.forClass(Collection.class);
        verify(client).sendSubscribe(eq(connection), eq(AngelOneSubscriptionMode.SNAP_QUOTE), captor.capture());
        assertEquals(4, captor.getValue().size());
    }

    @Test
    void stopAllConnectionsDisconnectsAndSuppressesReconnect() {
        when(client.disconnect(any(), anyInt(), anyString())).thenReturn(CompletableFuture.completedFuture(null));
        AngelOneWebSocketConnectionManager manager = manager(2, 10);

        manager.stopAllConnections();
        manager.onConnectionStateChanged(stateEvent(manager.getConnections().getFirst().getConnectionId(),
                ConnectionState.DISCONNECTED));

        verify(client, times(2)).disconnect(any(), eq(1000), anyString());
        verifyNoInteractions(reconnectManager);
    }
}
