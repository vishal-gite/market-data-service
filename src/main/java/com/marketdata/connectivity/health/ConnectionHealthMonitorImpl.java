package com.marketdata.connectivity.health;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.connectivity.connection.ConnectionRegistry;
import com.marketdata.connectivity.connection.ConnectionStateManager;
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
    private final ConnectionStateManager stateManager;
    private final Duration silenceTolerance;

    public ConnectionHealthMonitorImpl(
            ConnectionRegistry registry,
            HeartbeatMonitor heartbeatMonitor,
            ConnectionStateManager stateManager,
            ApplicationProperties properties
    ) {
        this.registry = registry;
        this.heartbeatMonitor = heartbeatMonitor;
        this.stateManager = stateManager;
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
            if (conn.getState() == ConnectionState.CONNECTED) {
                if (heartbeatMonitor.isStalled(conn.getConnectionId(), silenceTolerance)) {
                    long silenceMillis = heartbeatMonitor.getSilenceDuration(conn.getConnectionId()).toMillis();
                    log.error("DEAD SOCKET DETECTED on channel [{}]! Silence duration: {}ms > limit {}ms. Forcing socket abort!",
                            conn.getConnectionId(),
                            silenceMillis,
                            silenceTolerance.toMillis()
                    );
                    // Capture the suspect socket reference now; it is re-validated below immediately
                    // before mutating shared state, so a reconnect that installs a new, healthy
                    // socket between this point and the synchronized block cannot be aborted by us.
                    var suspectSocket = conn.getSocket();
                    // Hard kill socket to stop a stalled channel from lingering. java.net.http.WebSocket#abort()
                    // does NOT invoke the Listener's onClose/onError (per its Javadoc contract: "no further
                    // invocations of the listener will occur"), so the connection would otherwise remain stuck
                    // in CONNECTED state forever and this audit would keep re-detecting + re-aborting the same
                    // dead socket every cycle without ever triggering a reconnect. We must perform the state
                    // transition here ourselves so ReconnectManager (wired off state-change events) actually runs.
                    //
                    // Synchronizing on the connection and re-validating its current socket identity + state
                    // immediately before acting guards against a race where a reconnect completes (installing
                    // a new, healthy socket via JavaNetKiteWebSocketClient's own matching synchronized block)
                    // in between the staleness check above and this decision: without this, a newly
                    // reconnected healthy connection could be incorrectly aborted/disconnected based on a
                    // stale liveness observation of the connection's previous socket.
                    synchronized (conn) {
                        if (conn.getState() == ConnectionState.CONNECTED && conn.getSocket() == suspectSocket) {
                            if (suspectSocket != null) {
                                suspectSocket.abort();
                            }
                            stateManager.transitionState(
                                    conn,
                                    ConnectionState.DISCONNECTED,
                                    "Dead socket detected: forced abort after " + silenceMillis + "ms of silence"
                            );
                        } else {
                            log.debug("Skipping abort on [{}]: connection was already superseded by a newer " +
                                    "socket/state before the audit could act", conn.getConnectionId());
                        }
                    }
                }
            }
        }
    }
}