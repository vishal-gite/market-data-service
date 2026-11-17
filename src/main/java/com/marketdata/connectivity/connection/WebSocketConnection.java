package com.marketdata.connectivity.connection;

import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.model.ConnectionState;

import java.net.http.WebSocket;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class WebSocketConnection {

    private final ConnectionIdentifier connectionId;
    private final AtomicReference<WebSocket> activeWebSocket = new AtomicReference<>();
    private final AtomicReference<ConnectionState> currentState = new AtomicReference<>(ConnectionState.DISCONNECTED);
    private final AtomicReference<Instant> connectedAt = new AtomicReference<>();
    private final AtomicReference<Instant> lastActivityAt = new AtomicReference<>(Instant.now());

    private final AtomicLong totalFramesReceived = new AtomicLong(0);
    private final AtomicLong totalBytesReceived = new AtomicLong(0);
    private final AtomicLong reconnectCount = new AtomicLong(0);

    public WebSocketConnection(ConnectionIdentifier connectionId) {
        this.connectionId = connectionId;
    }

    public ConnectionIdentifier getConnectionId() {
        return connectionId;
    }

    public ConnectionState getState() {
        return currentState.get();
    }

    public void setState(ConnectionState newState) {
        this.currentState.set(newState);
        if (newState == ConnectionState.CONNECTED) {
            this.connectedAt.set(Instant.now());
            recordActivity();
        } else if (newState == ConnectionState.DISCONNECTED || newState == ConnectionState.FAILED) {
            this.activeWebSocket.set(null);
        }
    }

    public WebSocket getSocket() {
        return activeWebSocket.get();
    }

    public void setSocket(WebSocket webSocket) {
        this.activeWebSocket.set(webSocket);
    }

    public void recordFrame(int byteCount) {
        totalFramesReceived.incrementAndGet();
        totalBytesReceived.addAndGet(byteCount);
        recordActivity();
    }

    public void recordActivity() {
        lastActivityAt.set(Instant.now());
    }

    public void incrementReconnectCount() {
        reconnectCount.incrementAndGet();
    }

    public Instant getLastActivityAt() {
        return lastActivityAt.get();
    }

    public Instant getConnectedAt() {
        return connectedAt.get();
    }

    public long getTotalFramesReceived() {
        return totalFramesReceived.get();
    }

    public long getTotalBytesReceived() {
        return totalBytesReceived.get();
    }

    public long getReconnectCount() {
        return reconnectCount.get();
    }
}