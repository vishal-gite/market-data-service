package com.marketdata.connectivity.websocket;

import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.ingestion.service.MarketDataIngestionService;
import com.marketdata.observability.health.WebSocketLivenessHealthIndicator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.util.concurrent.CompletionStage;

public class WebSocketFrameListener implements WebSocket.Listener {

    private static final Logger log = LoggerFactory.getLogger(WebSocketFrameListener.class);
    private static final int MAX_WEBSOCKET_MESSAGE_SIZE = 65536; // 64 KB limit

    private final WebSocketConnection connection;
    private final MarketDataIngestionService ingestionService;
    private final HeartbeatMonitor heartbeatMonitor;
    private final WebSocketLivenessHealthIndicator livenessHealthIndicator;
    private final Runnable onClosedCallback;

    private final ByteArrayOutputStream fragmentBuffer = new ByteArrayOutputStream(4096);

    public WebSocketFrameListener(
            WebSocketConnection connection,
            MarketDataIngestionService ingestionService,
            HeartbeatMonitor heartbeatMonitor,
            WebSocketLivenessHealthIndicator livenessHealthIndicator,
            Runnable onClosedCallback
    ) {
        this.connection = connection;
        this.ingestionService = ingestionService;
        this.heartbeatMonitor = heartbeatMonitor;
        this.livenessHealthIndicator = livenessHealthIndicator;
        this.onClosedCallback = onClosedCallback;
    }

    @Override
    public void onOpen(WebSocket webSocket) {
        log.info("WebSocket transport channel OPENED for {}", connection.getConnectionId());
        connection.setSocket(webSocket);
        webSocket.request(1);
    }

    @Override
    public CompletionStage<?> onBinary(WebSocket webSocket, ByteBuffer data, boolean last) {
        int length = data.remaining();
        if (length > 0) {
            if (fragmentBuffer.size() + length > MAX_WEBSOCKET_MESSAGE_SIZE) {
                log.error("CRITICAL: WebSocket fragmented message exceeded max size limit of {} bytes on [{}]. Discarding buffer.",
                        MAX_WEBSOCKET_MESSAGE_SIZE, connection.getConnectionId());
                fragmentBuffer.reset();
                webSocket.request(1);
                return null;
            }

            byte[] chunk = new byte[length];
            data.get(chunk);
            try {
                fragmentBuffer.write(chunk);
            } catch (IOException e) {
                log.error("Failed to accumulate WebSocket binary frame fragment", e);
            }
        }

        if (last) {
            byte[] completePayload = fragmentBuffer.toByteArray();
            fragmentBuffer.reset();

            int totalLength = completePayload.length;
            if (totalLength > 0) {
                connection.recordFrame(totalLength);
                heartbeatMonitor.recordActivity(connection.getConnectionId());
                livenessHealthIndicator.recordPacketReceived();
                ingestionService.handleIncomingBinaryFrame(completePayload, connection.getConnectionId().value());
            }
        }

        webSocket.request(1);
        return null;
    }

    @Override
    public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
        String text = data.toString();
        log.info("WebSocket text control frame received on [{}]: {}", connection.getConnectionId(), text);

        connection.recordActivity();
        heartbeatMonitor.recordActivity(connection.getConnectionId());

        webSocket.request(1);
        return null;
    }

    @Override
    public CompletionStage<?> onPing(WebSocket webSocket, ByteBuffer message) {
        connection.recordActivity();
        heartbeatMonitor.recordActivity(connection.getConnectionId());
        webSocket.request(1);
        return WebSocket.Listener.super.onPing(webSocket, message);
    }

    @Override
    public CompletionStage<?> onPong(WebSocket webSocket, ByteBuffer message) {
        connection.recordActivity();
        heartbeatMonitor.recordActivity(connection.getConnectionId());
        webSocket.request(1);
        return null;
    }

    @Override
    public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
        log.warn("WebSocket channel CLOSED gracefully by remote server on [{}]: status={}, reason='{}'",
                connection.getConnectionId(), statusCode, reason);
        fragmentBuffer.reset();
        onClosedCallback.run();
        return null;
    }

    @Override
    public void onError(WebSocket webSocket, Throwable error) {
        log.error("WebSocket transport error occurred on channel [{}]", connection.getConnectionId(), error);
        fragmentBuffer.reset();
        onClosedCallback.run();
    }
}