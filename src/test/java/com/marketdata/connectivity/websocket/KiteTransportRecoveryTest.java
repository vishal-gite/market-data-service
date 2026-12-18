package com.marketdata.connectivity.websocket;

import com.marketdata.connectivity.connection.ConnectionStateManager;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.model.ConnectionState;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.connectivity.session.BrokerSessionClient;
import com.marketdata.connectivity.session.BrokerSessionProperties;
import com.marketdata.ingestion.service.MarketDataIngestionService;
import com.marketdata.observability.health.WebSocketLivenessHealthIndicator;
import org.junit.jupiter.api.Test;
import org.springframework.context.ApplicationEventPublisher;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.net.http.WebSocketHandshakeException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class KiteTransportRecoveryTest {
    private static final BrokerSessionClient.Credentials SESSION =
            new BrokerSessionClient.Credentials("fixture-key", "fixture-token", 1, UUID.randomUUID());

    @Test
    void terminalErrorRetiresLocalTransportAndUsesOnlyAnAlreadyAllocatedSpare() {
        var fixture = new Fixture(2);
        var old = fixture.open();
        old.listener.onError(old.socket, new IOException("fixture transport failure"));
        assertEquals(ConnectionState.DISCONNECTED, fixture.connection.getState());

        var replacement = fixture.open();
        old.listener.onBinary(old.socket, ByteBuffer.wrap(new byte[] {1, 2}), true);
        old.listener.onError(old.socket, new IOException("stale callback"));
        assertSame(replacement.socket, fixture.connection.getSocket());
        verifyNoInteractions(fixture.ingestion);

        replacement.listener.onClose(replacement.socket, 1006, "");
        assertThrows(Exception.class, () -> fixture.client.connect(fixture.connection, SESSION).get(2, TimeUnit.SECONDS));
        assertEquals(2, fixture.handshakes.size(), "Both unconfirmed sockets remain charged");
    }

    @Test
    void stalledCloseTimesOutButLaterPeerConfirmationReturnsTheSlot() throws Exception {
        var fixture = new Fixture(1);
        var old = fixture.open();
        var close = fixture.client.disconnect(fixture.connection, 1000, "Fixture stall");
        verify(old.socket).sendClose(1000, "Fixture stall");
        assertThrows(ExecutionException.class, () -> close.get(2, TimeUnit.SECONDS));
        assertThrows(ExecutionException.class, () -> fixture.client.connect(fixture.connection, SESSION).get(2, TimeUnit.SECONDS));
        assertEquals(1, fixture.handshakes.size(), "Timeout cannot free the socket slot");
        verify(old.socket, never()).abort();
        old.listener.onClose(old.socket, 1000, "fixture peer acknowledgement");
        assertSame(fixture.open().socket, fixture.connection.getSocket());
    }

    @Test
    void rejectedUpgradeReturnsItsSlotButInterruptedAndInvalid101UpgradesDoNot() throws Exception {
        var fixture = new Fixture(2);
        var refused = fixture.client.connect(fixture.connection, SESSION);
        fixture.handshakes.getLast().gate.completeExceptionally(rejection(503));
        assertThrows(ExecutionException.class, () -> refused.get(2, TimeUnit.SECONDS));

        var interrupted = fixture.client.connect(fixture.connection, SESSION);
        fixture.handshakes.getLast().gate.cancel(false);
        assertThrows(ExecutionException.class, () -> interrupted.get(2, TimeUnit.SECONDS));

        var invalidUpgrade = fixture.client.connect(fixture.connection, SESSION);
        assertEquals(3, fixture.handshakes.size(), "The definitive refusal returned its slot");
        fixture.handshakes.getLast().gate.completeExceptionally(rejection(101));
        assertThrows(ExecutionException.class, () -> invalidUpgrade.get(2, TimeUnit.SECONDS));
        assertThrows(ExecutionException.class, () -> fixture.client.connect(fixture.connection, SESSION).get(2, TimeUnit.SECONDS));
        assertEquals(3, fixture.handshakes.size(), "Neither ambiguous result returned capacity");
    }

    private static WebSocketHandshakeException rejection(int status) {
        HttpResponse<?> response = mock(HttpResponse.class);
        when(response.statusCode()).thenReturn(status);
        return new WebSocketHandshakeException(response);
    }

    private record Handshake(WebSocket.Listener listener, WebSocket socket, CompletableFuture<WebSocket> gate) {
        Handshake(WebSocket.Listener listener) {
            this(listener, mock(WebSocket.class), new CompletableFuture<>());
        }
    }

    private static final class Fixture {
        final ArrayDeque<Handshake> handshakes = new ArrayDeque<>();
        final WebSocketConnection connection = new WebSocketConnection(new ConnectionIdentifier("fixture"));
        final MarketDataIngestionService ingestion = mock(MarketDataIngestionService.class);
        final JavaNetKiteWebSocketClient client;

        Fixture(int slots) {
            var http = mock(HttpClient.class);
            var builder = mock(WebSocket.Builder.class, RETURNS_SELF);
            when(http.newWebSocketBuilder()).thenReturn(builder);
            when(builder.buildAsync(any(URI.class), any())).thenAnswer(invocation -> {
                var handshake = new Handshake(invocation.getArgument(1));
                handshakes.add(handshake);
                return handshake.gate;
            });
            var sessions = mock(BrokerSessionClient.class);
            when(sessions.isUsable(1)).thenReturn(true);
            when(sessions.claimSockets(anyInt())).thenAnswer(invocation -> invocation.<Integer>getArgument(0) <= slots);
            var owner = mock(LiveGatewayOwnership.class);
            when(owner.acceptsLiveWork()).thenReturn(true);
            var properties = new BrokerSessionProperties(null, null, null, null, null, null, true,
                    Duration.ofSeconds(1), Duration.ofSeconds(1), Duration.ofMinutes(1),
                    Duration.ofSeconds(10), Duration.ZERO, Duration.ofMillis(100));
            client = new JavaNetKiteWebSocketClient(http, ingestion, mock(HeartbeatMonitor.class),
                    new ConnectionStateManager(mock(ApplicationEventPublisher.class)),
                    mock(WebSocketLivenessHealthIndicator.class), null, null, properties, sessions, owner,
                    "ws://127.0.0.1:8099", Duration.ofSeconds(1));
        }

        Handshake open() {
            int attempted = handshakes.size();
            var connectionAttempt = client.connect(connection, SESSION);
            assertEquals(attempted + 1, handshakes.size(), "Expected a replacement handshake");
            var next = handshakes.getLast();
            next.listener.onOpen(next.socket);
            next.gate.complete(next.socket);
            connectionAttempt.join();
            return next;
        }
    }
}
