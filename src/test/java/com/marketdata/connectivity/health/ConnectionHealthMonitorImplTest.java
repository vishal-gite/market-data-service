package com.marketdata.connectivity.health;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.connectivity.connection.ConnectionRegistry;
import com.marketdata.connectivity.websocket.KiteWebSocketClient;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.model.ConnectionState;
import com.marketdata.historical.HistoricalTestProperties;
import org.junit.jupiter.api.Test;

import java.net.http.WebSocket;
import java.time.Duration;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Regression coverage for stalled-socket detection and its replacement race. */
class ConnectionHealthMonitorImplTest {

    private final ApplicationProperties properties = HistoricalTestProperties.create();

    @Test
    void deadSocketDetectionRequestsPeerCloseBeforeReplacement() {
        ConnectionRegistry registry = new ConnectionRegistry();
        HeartbeatMonitor heartbeatMonitor = mock(HeartbeatMonitor.class);
        KiteWebSocketClient webSockets = mock(KiteWebSocketClient.class);
        WebSocketConnection connection = registry.getPrimary();
        WebSocket socket = mock(WebSocket.class);
        connection.setSocket(socket);
        connection.setState(ConnectionState.CONNECTED);

        when(heartbeatMonitor.isStalled(connection.getConnectionId(), properties.health().staleTickThreshold()))
                .thenReturn(true);
        when(heartbeatMonitor.getSilenceDuration(connection.getConnectionId()))
                .thenReturn(Duration.ofSeconds(20));

        ConnectionHealthMonitorImpl monitor =
                new ConnectionHealthMonitorImpl(registry, heartbeatMonitor, webSockets, properties);

        monitor.auditLiveness();

        verify(webSockets).disconnect(connection, 1000, "Stalled Kite socket");
    }

    @Test
    void healthyConnectionKeepsItsTransport() {
        ConnectionRegistry registry = new ConnectionRegistry();
        HeartbeatMonitor heartbeatMonitor = mock(HeartbeatMonitor.class);
        KiteWebSocketClient webSockets = mock(KiteWebSocketClient.class);
        WebSocketConnection connection = registry.getPrimary();
        WebSocket socket = mock(WebSocket.class);
        connection.setSocket(socket);
        connection.setState(ConnectionState.CONNECTED);

        when(heartbeatMonitor.isStalled(connection.getConnectionId(), properties.health().staleTickThreshold()))
                .thenReturn(false);

        ConnectionHealthMonitorImpl monitor =
                new ConnectionHealthMonitorImpl(registry, heartbeatMonitor, webSockets, properties);

        monitor.auditLiveness();

        verify(socket, never()).abort();
        org.mockito.Mockito.verifyNoInteractions(webSockets);
    }

    @Test
    void nonConnectedConnectionIsSkippedEvenIfSilenceWouldOtherwiseBreachThreshold() {
        ConnectionRegistry registry = new ConnectionRegistry();
        HeartbeatMonitor heartbeatMonitor = mock(HeartbeatMonitor.class);
        KiteWebSocketClient webSockets = mock(KiteWebSocketClient.class);
        WebSocketConnection connection = registry.getPrimary();
        connection.setState(ConnectionState.RECONNECTING);

        ConnectionHealthMonitorImpl monitor =
                new ConnectionHealthMonitorImpl(registry, heartbeatMonitor, webSockets, properties);

        monitor.auditLiveness();

        verify(heartbeatMonitor, never()).isStalled(
                org.mockito.ArgumentMatchers.any(ConnectionIdentifier.class), org.mockito.ArgumentMatchers.any());
        org.mockito.Mockito.verifyNoInteractions(webSockets);
    }

    @Test
    void replacementBetweenStalenessCheckAndCloseDecisionKeepsTheNewSocket() {
        // The captured suspect socket must still be the current socket at the close decision.
        ConnectionRegistry registry = new ConnectionRegistry();
        HeartbeatMonitor heartbeatMonitor = mock(HeartbeatMonitor.class);
        KiteWebSocketClient webSockets = mock(KiteWebSocketClient.class);
        WebSocketConnection realConnection = registry.getPrimary();
        WebSocket oldSocket = mock(WebSocket.class);
        WebSocket newSocket = mock(WebSocket.class);
        realConnection.setSocket(oldSocket);
        realConnection.setState(ConnectionState.CONNECTED);

        WebSocketConnection connection = org.mockito.Mockito.spy(realConnection);
        // First read (captured as the "suspect" socket before the synchronized block) observes
        // the old socket; the second read (the re-validation check inside the synchronized block)
        // observes the new socket installed by the concurrent reconnect in between.
        when(connection.getSocket()).thenReturn(oldSocket, newSocket);
        registry.register(connection);

        when(heartbeatMonitor.isStalled(connection.getConnectionId(), properties.health().staleTickThreshold()))
                .thenReturn(true);
        when(heartbeatMonitor.getSilenceDuration(connection.getConnectionId()))
                .thenReturn(Duration.ofSeconds(20));

        ConnectionHealthMonitorImpl monitor =
                new ConnectionHealthMonitorImpl(registry, heartbeatMonitor, webSockets, properties);

        monitor.auditLiveness();

        verify(oldSocket, never()).abort();
        verify(newSocket, never()).abort();
        org.mockito.Mockito.verifyNoInteractions(webSockets);
    }
}
