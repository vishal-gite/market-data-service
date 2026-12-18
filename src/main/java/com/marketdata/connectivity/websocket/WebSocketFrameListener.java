package com.marketdata.connectivity.websocket;

import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.rust.RustFrameForwardingBridge;
import com.marketdata.ingestion.service.MarketDataIngestionService;
import com.marketdata.observability.health.WebSocketLivenessHealthIndicator;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.util.concurrent.CompletionStage;
import java.util.function.BooleanSupplier;

public class WebSocketFrameListener implements WebSocket.Listener {

    private static final Logger log = LoggerFactory.getLogger(WebSocketFrameListener.class);
    private static final int MAX_WEBSOCKET_MESSAGE_SIZE = 65536; // 64 KB limit
    private static final ObjectMapper TEXT_FRAME_MAPPER = new ObjectMapper();
    private static final String PROVIDER_ID = "kite";

    private final WebSocketConnection connection;
    private final MarketDataIngestionService ingestionService;
    private final HeartbeatMonitor heartbeatMonitor;
    private final WebSocketLivenessHealthIndicator livenessHealthIndicator;
    private final Runnable onClosedCallback;
    private final RustFrameForwardingBridge rustForwardingBridge;
    private final MarketDataMetricsFacade metrics;
    private final BooleanSupplier sessionUsable;
    private final Runnable peerClosed;

    private final ByteArrayOutputStream fragmentBuffer = new ByteArrayOutputStream(4096);
    // A3 remediation: see DhanWebSocketFrameListener for rationale.
    private boolean discardingOversizedMessage = false;

    public WebSocketFrameListener(
            WebSocketConnection connection,
            MarketDataIngestionService ingestionService,
            HeartbeatMonitor heartbeatMonitor,
            WebSocketLivenessHealthIndicator livenessHealthIndicator,
            Runnable onClosedCallback
    ) {
        this(connection, ingestionService, heartbeatMonitor, livenessHealthIndicator, onClosedCallback, null);
    }

    /**
     * @param rustForwardingBridge when non-null and {@link RustFrameForwardingBridge#isSidecarHealthy()}
     *                             reports healthy, raw binary frames are forwarded to the Rust sidecar
     *                             instead of being decoded by the existing Java pipeline (Phase 2
     *                             mandate: no double-decoding of the same packet on the production hot
     *                             path). {@code null} preserves the original pure-Java decode path
     *                             unconditionally (used by existing tests and whenever the sidecar is
     *                             disabled).
     */
    public WebSocketFrameListener(
            WebSocketConnection connection,
            MarketDataIngestionService ingestionService,
            HeartbeatMonitor heartbeatMonitor,
            WebSocketLivenessHealthIndicator livenessHealthIndicator,
            Runnable onClosedCallback,
            RustFrameForwardingBridge rustForwardingBridge
    ) {
        this(connection, ingestionService, heartbeatMonitor, livenessHealthIndicator, onClosedCallback,
                rustForwardingBridge, null);
    }

    public WebSocketFrameListener(
            WebSocketConnection connection,
            MarketDataIngestionService ingestionService,
            HeartbeatMonitor heartbeatMonitor,
            WebSocketLivenessHealthIndicator livenessHealthIndicator,
            Runnable onClosedCallback,
            RustFrameForwardingBridge rustForwardingBridge,
            MarketDataMetricsFacade metrics
    ) {
        this(connection, ingestionService, heartbeatMonitor, livenessHealthIndicator, onClosedCallback,
                rustForwardingBridge, metrics, () -> true, () -> { });
    }

    WebSocketFrameListener(WebSocketConnection connection, MarketDataIngestionService ingestionService,
                           HeartbeatMonitor heartbeatMonitor, WebSocketLivenessHealthIndicator livenessHealthIndicator,
                           Runnable onClosedCallback, RustFrameForwardingBridge rustForwardingBridge,
                           MarketDataMetricsFacade metrics, BooleanSupplier sessionUsable, Runnable peerClosed) {
        this.connection = connection;
        this.ingestionService = ingestionService;
        this.heartbeatMonitor = heartbeatMonitor;
        this.livenessHealthIndicator = livenessHealthIndicator;
        this.onClosedCallback = onClosedCallback;
        this.rustForwardingBridge = rustForwardingBridge;
        this.metrics = metrics;
        this.sessionUsable = sessionUsable;
        this.peerClosed = peerClosed;
    }

    @Override
    public void onOpen(WebSocket webSocket) {
        log.info("WebSocket transport channel OPENED for {}", connection.getConnectionId());
        connection.setSocket(webSocket);
        heartbeatMonitor.recordActivity(connection.getConnectionId());
        webSocket.request(1);
    }

    @Override
    public CompletionStage<?> onBinary(WebSocket webSocket, ByteBuffer data, boolean last) {
        if (connection.getSocket() != webSocket) {
            // Guards against a delayed/in-flight binary frame from an old, superseded socket
            // (e.g. one whose close/abort is still propagating) being processed after a reconnect
            // has already installed a newer socket on this connection: it must not be forwarded to
            // ingestion, must not update heartbeat/activity, and must not affect connection state.
            log.debug("Ignoring binary frame from a stale, superseded socket on [{}]", connection.getConnectionId());
            return null;
        }
        if (!sessionUsable.getAsBoolean()) {
            fragmentBuffer.reset();
            discardingOversizedMessage = !last;
            webSocket.request(1);
            return null;
        }
        int length = data.remaining();
        if (length > 0) {
            if (discardingOversizedMessage) {
                // Already rejected this message; trailing fragments through "last" are
                // protocol-level discard, never accumulated (A3 remediation).
                if (metrics != null) {
                    metrics.incrementOversizedFramesRejected(PROVIDER_ID, "discarded_tail_after_overflow");
                }
            } else if (fragmentBuffer.size() + length > MAX_WEBSOCKET_MESSAGE_SIZE) {
                log.error("CRITICAL: WebSocket fragmented message exceeded max size limit of {} bytes on [{}]. Discarding message (protocol rejection, bounded memory protection).",
                        MAX_WEBSOCKET_MESSAGE_SIZE, connection.getConnectionId());
                if (metrics != null) {
                    metrics.incrementOversizedFramesRejected(PROVIDER_ID, "size_limit_exceeded");
                }
                fragmentBuffer.reset();
                discardingOversizedMessage = true;
            } else {
                byte[] chunk = new byte[length];
                data.get(chunk);
                try {
                    fragmentBuffer.write(chunk);
                } catch (IOException e) {
                    log.error("Failed to accumulate WebSocket binary frame fragment", e);
                }
            }
        }

        if (last) {
            boolean wasDiscarding = discardingOversizedMessage;
            discardingOversizedMessage = false;
            byte[] completePayload = fragmentBuffer.toByteArray();
            fragmentBuffer.reset();

            int totalLength = completePayload.length;
            if (!wasDiscarding && totalLength > 0) {
                connection.recordFrame(totalLength);
                heartbeatMonitor.recordActivity(connection.getConnectionId());
                livenessHealthIndicator.recordPacketReceived();

                String connectionId = connection.getConnectionId().value();
                // Phase 2: prefer the Rust sidecar's decode/validate/dedup/publish path when
                // healthy, never decoding the same raw frame in both languages. tryForward
                // returns false (sidecar absent/unhealthy/its bounded queue is full) when the
                // frame must instead take the original synchronous Java decode path below -
                // this guarantees every frame is processed exactly once, by exactly one path.
                boolean forwardedToRust = rustForwardingBridge != null
                        && rustForwardingBridge.tryForward(completePayload, connectionId, "kite");
                if (!forwardedToRust) {
                    ingestionService.handleIncomingBinaryFrame(completePayload, connectionId);
                }
            }
        }

        webSocket.request(1);
        return null;
    }

    @Override
    public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
        connection.recordActivity();
        heartbeatMonitor.recordActivity(connection.getConnectionId());

        // A provider error can echo credential fields. Classify the frame without logging its contents.
        try {
            JsonNode node = TEXT_FRAME_MAPPER.readTree(data.toString());
            if ("error".equalsIgnoreCase(node.path("type").asText())) {
                log.warn("Kite reported a WebSocket control error on [{}]", connection.getConnectionId());
            } else {
                log.debug("Kite WebSocket control frame on [{}]", connection.getConnectionId());
            }
        } catch (Exception parseFailure) {
            log.debug("Unreadable Kite WebSocket control frame on [{}]", connection.getConnectionId());
        }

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
        log.info("WebSocket channel closed by remote server on [{}]: status={}", connection.getConnectionId(), statusCode);
        fragmentBuffer.reset();
        discardingOversizedMessage = false;
        try {
            notifyClosedIfCurrentSocket(webSocket);
        } finally {
            peerClosed.run();
        }
        return null;
    }

    @Override
    public void onError(WebSocket webSocket, Throwable error) {
        log.warn("WebSocket transport error occurred on channel [{}]", connection.getConnectionId());
        fragmentBuffer.reset();
        discardingOversizedMessage = false;
        notifyClosedIfCurrentSocket(webSocket);
    }

    /**
     * Guards against a stale/superseded socket's close or error callback corrupting a newer
     * connection's state: a listener instance is bound to one specific {@link WebSocket}, but
     * delayed async callbacks (e.g. a slow graceful close completing after a subsequent reconnect
     * already installed a new socket on the same {@link WebSocketConnection}) could otherwise fire
     * after {@code connection}'s socket reference has already moved on, incorrectly transitioning
     * the new, healthy connection back to DISCONNECTED.
     */
    private void notifyClosedIfCurrentSocket(WebSocket webSocket) {
        if (connection.getSocket() == webSocket) {
            onClosedCallback.run();
        } else {
            log.debug("Ignoring close/error callback from a stale, superseded socket on [{}]",
                    connection.getConnectionId());
        }
    }
}
