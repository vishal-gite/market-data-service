package com.marketdata.connectivity.health;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.connectivity.connection.ConnectionRegistry;
import com.marketdata.connectivity.websocket.KiteWebSocketClient;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.model.ConnectionHealthSnapshot;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.model.ConnectionState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;

@Component
public class ConnectionHealthMonitorImpl implements ConnectionHealthMonitor {

    private static final Logger log = LoggerFactory.getLogger(ConnectionHealthMonitorImpl.class);

    private final ConnectionRegistry registry;
    private final HeartbeatMonitor heartbeatMonitor;
    private final KiteWebSocketClient webSocketClient;
    private final Duration silenceTolerance;

    public ConnectionHealthMonitorImpl(
            ConnectionRegistry registry,
            HeartbeatMonitor heartbeatMonitor,
            KiteWebSocketClient webSocketClient,
            ApplicationProperties properties
    ) {
        this.registry = registry;
        this.heartbeatMonitor = heartbeatMonitor;
        this.webSocketClient = webSocketClient;
        this.silenceTolerance = properties.health().staleTickThreshold();
    }

    @Override
    public ConnectionHealthSnapshot inspect(ConnectionIdentifier id) {
        WebSocketConnection conn = registry.get(id).orElseThrow();
        Duration silence = heartbeatMonitor.getSilenceDuration(id);
        boolean isStalled = conn.getState() == ConnectionState.CONNECTED && silence.compareTo(silenceTolerance) > 0;

        return new ConnectionHealthSnapshot(
                conn.getConnectionId(),
                conn.getState(),
                conn.getTotalFramesReceived(),
                conn.getTotalBytesReceived(),
                conn.getReconnectCount(),
                conn.getConnectedAt(),
                heartbeatMonitor.getLastActivity(id),
                silence.toMillis(),
                isStalled
        );
    }

    @Override
    public List<ConnectionHealthSnapshot> inspectAll() {
        return registry.getAll().stream()
                .map(c -> inspect(c.getConnectionId()))
                .toList();
    }

    @Override
    public void auditLiveness() {
        for (WebSocketConnection conn : registry.getAll()) {
            var suspectSocket = conn.getSocket();
            if (suspectSocket == null || conn.getState() != ConnectionState.CONNECTED
                    || !heartbeatMonitor.isStalled(conn.getConnectionId(), silenceTolerance)) {
                continue;
            }
            synchronized (conn) {
                if (conn.getState() == ConnectionState.CONNECTED && conn.getSocket() == suspectSocket
                        && heartbeatMonitor.isStalled(conn.getConnectionId(), silenceTolerance)) {
                    log.warn("Kite socket [{}] stalled for {}ms", conn.getConnectionId(),
                            heartbeatMonitor.getSilenceDuration(conn.getConnectionId()).toMillis());
                    webSocketClient.disconnect(conn, 1000, "Stalled Kite socket");
                }
            }
        }
    }
}
