package com.marketdata.connectivity.manager;

import com.marketdata.connectivity.connection.ConnectionRegistry;
import com.marketdata.connectivity.connection.ConnectionStateManager;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.health.ConnectionHealthMonitor;
import com.marketdata.connectivity.model.ConnectionState;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.connectivity.reconnect.ReconnectManager;
import com.marketdata.connectivity.session.BrokerSessionClient;
import com.marketdata.connectivity.session.BrokerSessionClient.Credentials;
import com.marketdata.connectivity.websocket.KiteWebSocketClient;
import com.marketdata.observability.health.WebSocketLivenessHealthIndicator;
import com.marketdata.subscription.model.SubscriptionMode;
import com.marketdata.subscription.model.SubscriptionPriority;
import com.marketdata.subscription.model.SubscriptionRecord;
import com.marketdata.subscription.model.SubscriptionStatus;
import com.marketdata.subscription.repository.SubscriptionRepository;
import org.junit.jupiter.api.Test;

import java.net.http.WebSocket;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class KiteGenerationRecoveryTest {
    private static final Credentials FIRST = credentials(1);
    private static final Credentials NEXT = credentials(2);

    @Test
    void rotationWhileOldHandshakeIsPendingConnectsOnlyTheLatestAndReplaysOnce() {
        var fixture = new Fixture();
        var old = fixture.gate(FIRST);
        var next = fixture.gate(NEXT);
        fixture.manager.reconcileBrokerSession();
        fixture.current.set(NEXT);
        var race = new CompletableFuture<Void>();
        var watchdog = race.thenRunAsync(fixture.manager::runWatchdogAudit);
        var reconnect = race.thenRunAsync(() -> fixture.manager.forceReconnect(fixture.connection.getConnectionId()));
        race.complete(null);
        CompletableFuture.allOf(watchdog, reconnect).orTimeout(2, TimeUnit.SECONDS).join();
        verify(fixture.client, never()).connect(fixture.connection, NEXT);

        old.complete(null);
        fixture.manager.runWatchdogAudit();
        verify(fixture.client).connect(fixture.connection, NEXT);
        verify(fixture.client, never()).sendSubscribe(any(), any());
        next.complete(null);
        verify(fixture.client).sendSubscribe(fixture.connection, List.of(41L));
        assertEquals(ConnectionState.CONNECTED, fixture.connection.getState());
    }

    @Test
    void usabilityReturningDuringPendingSuspensionRecoversEvenWithTheSameGeneration() {
        var fixture = new Fixture();
        var first = fixture.gate(FIRST);
        fixture.manager.reconcileBrokerSession();
        first.complete(null);
        var close = new CompletableFuture<Void>();
        fixture.closeWith(close);
        fixture.current.set(null);
        fixture.manager.reconcileBrokerSession();
        fixture.current.set(FIRST);
        fixture.manager.reconcileBrokerSession();
        verify(fixture.client).connect(fixture.connection, FIRST);

        var replacement = fixture.gate(FIRST);
        close.complete(null);
        fixture.manager.runWatchdogAudit();
        verify(fixture.client, times(2)).connect(fixture.connection, FIRST);
        replacement.complete(null);
        verify(fixture.client, times(2)).sendSubscribe(fixture.connection, List.of(41L));
        assertEquals(ConnectionState.CONNECTED, fixture.connection.getState());
    }

    @Test
    void shutdownDuringHandshakeClosesTheAttemptAndDoesNotStartQueuedGeneration() {
        var fixture = new Fixture();
        var old = fixture.gate(FIRST);
        fixture.manager.reconcileBrokerSession();
        fixture.current.set(NEXT);
        fixture.manager.reconcileBrokerSession();
        var stopped = fixture.manager.stopAllConnections("fixture stop");
        old.complete(null);
        stopped.orTimeout(2, TimeUnit.SECONDS).join();
        fixture.manager.runWatchdogAudit();
        verify(fixture.client, never()).connect(fixture.connection, NEXT);
        verify(fixture.client, never()).sendSubscribe(any(), any());
        verify(fixture.sessions).releaseSockets();
    }

    @Test
    void ownershipLossDuringHandshakeNeverConnectsQueuedGenerationOrReplays() {
        var fixture = new Fixture();
        var old = fixture.gate(FIRST);
        fixture.manager.reconcileBrokerSession();
        fixture.current.set(NEXT);
        fixture.manager.reconcileBrokerSession();
        when(fixture.owner.acceptsLiveWork()).thenReturn(false);
        old.complete(null);
        fixture.manager.runWatchdogAudit();
        verify(fixture.client).disconnect(eq(fixture.connection), eq(1000), anyString());
        verify(fixture.client, never()).connect(fixture.connection, NEXT);
        verify(fixture.client, never()).sendSubscribe(any(), any());
    }

    private static Credentials credentials(long generation) {
        return new Credentials("fixture-key", "fixture-token", generation, UUID.randomUUID());
    }

    private static final class Fixture {
        final KiteWebSocketClient client = mock(KiteWebSocketClient.class);
        final BrokerSessionClient sessions = mock(BrokerSessionClient.class);
        final LiveGatewayOwnership owner = mock(LiveGatewayOwnership.class);
        final AtomicReference<Credentials> current = new AtomicReference<>(FIRST);
        final WebSocketConnection connection;
        final WebSocketConnectionManagerImpl manager;

        Fixture() {
            var registry = new ConnectionRegistry();
            connection = registry.getPrimary();
            var state = mock(ConnectionStateManager.class);
            doAnswer(invocation -> {
                invocation.<WebSocketConnection>getArgument(0).setState(invocation.getArgument(1));
                return null;
            }).when(state).transitionState(any(), any(), anyString());
            var subscriptions = mock(SubscriptionRepository.class);
            when(subscriptions.findAllActive()).thenReturn(List.of(new SubscriptionRecord(UUID.randomUUID(),
                    41L, "NIFTY", "NSE", SubscriptionMode.QUOTE, SubscriptionStatus.ACTIVE,
                    SubscriptionPriority.CRITICAL_SPOT, connection.getConnectionId().value(),
                    "fixture", Instant.EPOCH, Instant.EPOCH, null)));
            when(owner.acceptsLiveWork()).thenReturn(true);
            when(sessions.current()).thenAnswer(invocation -> Optional.ofNullable(current.get()));
            when(sessions.isUsable(anyLong())).thenAnswer(invocation ->
                    sessions.current().filter(credential -> credential.generation() == invocation.<Long>getArgument(0)).isPresent());
            when(sessions.claimSockets(1)).thenReturn(true);
            closeWith(CompletableFuture.completedFuture(null));
            manager = new WebSocketConnectionManagerImpl(client, registry, state, mock(ReconnectManager.class),
                    mock(ConnectionHealthMonitor.class), sessions, subscriptions,
                    mock(WebSocketLivenessHealthIndicator.class), owner);
        }

        void closeWith(CompletableFuture<Void> close) {
            doAnswer(invocation -> close.thenRun(() -> connection.setState(ConnectionState.DISCONNECTED)))
                    .when(client).disconnect(eq(connection), eq(1000), anyString());
        }

        CompletableFuture<Void> gate(Credentials credentials) {
            var gate = new CompletableFuture<Void>();
            doAnswer(invocation -> {
                connection.setState(ConnectionState.CONNECTING);
                return gate.thenRun(() -> {
                    connection.setSocket(mock(WebSocket.class));
                    connection.setState(ConnectionState.CONNECTED);
                });
            }).when(client).connect(connection, credentials);
            return gate;
        }
    }
}
