package com.marketdata.connectivity.health;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.connectivity.connection.ConnectionRegistry;
import com.marketdata.connectivity.connection.ConnectionStateManager;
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

/**
 * Regression coverage for the Phase 1 P0 fix: a dead/stalled socket must result in an explicit
 * {@link ConnectionStateManager} transition, not merely {@link WebSocket#abort()}. Prior to this
 * fix, {@code abort()} alone left {@link ConnectionState#CONNECTED} in place forever (per the
 * JDK contract, {@code abort()} never invokes the Listener's onClose/onError), so
 * {@code ReconnectManager} - which is wired off state-change events - never ran and the audit
 * loop re-detected + re-aborted the same dead socket indefinitely.
 */
class ConnectionHealthMonitorImplTest {

    private final ApplicationProperties properties = HistoricalTestProperties.create();

    @Test
    void deadSocketDetectionAbortsSocketAndTransitionsStateToDisconnected() {
        ConnectionRegistry registry = new ConnectionRegistry();
        HeartbeatMonitor heartbeatMonitor = mock(HeartbeatMonitor.class);
        ConnectionStateManager stateManager = mock(ConnectionStateManager.class);
        WebSocketConnection connection = registry.getPrimary();
        WebSocket socket = mock(WebSocket.class);
        connection.setSocket(socket);
        connection.setState(ConnectionState.CONNECTED);

        when(heartbeatMonitor.isStalled(connection.getConnectionId(), properties.health().staleTickThreshold()))
                .thenReturn(true);
        when(heartbeatMonitor.getSilenceDuration(connection.getConnectionId()))
                .thenReturn(Duration.ofSeconds(20));

        ConnectionHealthMonitorImpl monitor =
                new ConnectionHealthMonitorImpl(registry, heartbeatMonitor, stateManager, properties);

        monitor.auditLiveness();

        verify(socket).abort();
        verify(stateManager).transitionState(
                org.mockito.ArgumentMatchers.eq(connection),
                org.mockito.ArgumentMatchers.eq(ConnectionState.DISCONNECTED),
                org.mockito.ArgumentMatchers.anyString()
        );
    }

    @Test
    void healthyConnectionIsNeitherAbortedNorTransitioned() {
        ConnectionRegistry registry = new ConnectionRegistry();
        HeartbeatMonitor heartbeatMonitor = mock(HeartbeatMonitor.class);
        ConnectionStateManager stateManager = mock(ConnectionStateManager.class);
        WebSocketConnection connection = registry.getPrimary();
        WebSocket socket = mock(WebSocket.class);
        connection.setSocket(socket);
        connection.setState(ConnectionState.CONNECTED);

        when(heartbeatMonitor.isStalled(connection.getConnectionId(), properties.health().staleTickThreshold()))
                .thenReturn(false);

        ConnectionHealthMonitorImpl monitor =
                new ConnectionHealthMonitorImpl(registry, heartbeatMonitor, stateManager, properties);

        monitor.auditLiveness();

        verify(socket, never()).abort();
        verify(stateManager, never()).transitionState(
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.anyString());
    }

    @Test
    void nonConnectedConnectionIsSkippedEvenIfSilenceWouldOtherwiseBreachThreshold() {
        ConnectionRegistry registry = new ConnectionRegistry();
        HeartbeatMonitor heartbeatMonitor = mock(HeartbeatMonitor.class);
        ConnectionStateManager stateManager = mock(ConnectionStateManager.class);
        WebSocketConnection connection = registry.getPrimary();
        connection.setState(ConnectionState.RECONNECTING);

        ConnectionHealthMonitorImpl monitor =
                new ConnectionHealthMonitorImpl(registry, heartbeatMonitor, stateManager, properties);

        monitor.auditLiveness();

        verify(heartbeatMonitor, never()).isStalled(
                org.mockito.ArgumentMatchers.any(ConnectionIdentifier.class), org.mockito.ArgumentMatchers.any());
        verify(stateManager, never()).transitionState(
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.anyString());
    }

    @Test
    void raceWhereConnectionIsReconnectedBetweenStalenessCheckAndAbortDecisionSkipsTheAbort() {
        // Models the TOCTOU race identified in review: the health monitor observes staleness
        // against an old socket, but a concurrent reconnect (synchronized on the same connection,
        // see JavaNetKiteWebSocketClient#connect) installs a new socket and transitions back to
        // CONNECTED before this monitor's synchronized abort-decision block actually runs. The
        // re-validated socket-identity check inside that block must then skip the abort rather
        // than tearing down the freshly reconnected, healthy connection.
        ConnectionRegistry registry = new ConnectionRegistry();
        HeartbeatMonitor heartbeatMonitor = mock(HeartbeatMonitor.class);
        ConnectionStateManager stateManager = mock(ConnectionStateManager.class);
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
                new ConnectionHealthMonitorImpl(registry, heartbeatMonitor, stateManager, properties);

        monitor.auditLiveness();

        verify(oldSocket, never()).abort();
        verify(newSocket, never()).abort();
        verify(stateManager, never()).transitionState(
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.anyString());
    }
}
