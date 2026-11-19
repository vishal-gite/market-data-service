package com.marketdata.connectivity.websocket;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.rust.RustFrameForwardingBridge;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;

/**
 * Angel One-specific WebSocket listener. A parallel class to {@link WebSocketFrameListener}
 * (Kite) and {@link DhanWebSocketFrameListener} (both deliberately untouched), because:
 * <ol>
 *   <li>the Kite listener's non-forwarded fallback is the Kite Java decoder, which would
 *       mis-decode Angel One's Little Endian packets - there is no Java Angel One decoder, so
 *       unforwarded frames are counted and dropped;</li>
 *   <li>Angel One's text frames are its own protocol: the literal {@code "pong"} heartbeat
 *       reply and JSON error responses {@code {"correlationID","errorCode","errorMessage"}}
 *       (official "WebSocket Streaming 2.0" docs; codes E1001 invalid payload, E1002
 *       subscription limit exceeded).</li>
 * </ol>
 * Market data arrives as binary messages, one packet per message (official docs / SDK
 * {@code _on_data}); fragments are reassembled before the complete message is forwarded.
 */
public class AngelOneWebSocketFrameListener implements WebSocket.Listener {

    public static final String PROVIDER_ID = "angel_one";
    static final String PONG = "pong";

    private static final Logger log = LoggerFactory.getLogger(AngelOneWebSocketFrameListener.class);
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int MAX_WEBSOCKET_MESSAGE_SIZE = 65536;
    private static final long UNFORWARDED_LOG_EVERY = 10_000;

    private final WebSocketConnection connection;
    private final HeartbeatMonitor heartbeatMonitor;
    private final Runnable onClosedCallback;
    private final RustFrameForwardingBridge rustForwardingBridge;
    private final BiConsumer<String, String> errorResponseHandler;
    private final AtomicLong unforwardedFrames;
    private final MarketDataMetricsFacade metrics;

    private final ByteArrayOutputStream fragmentBuffer = new ByteArrayOutputStream(512);
    private final StringBuilder textBuffer = new StringBuilder();
    // A3 remediation: see DhanWebSocketFrameListener for rationale - trailing fragments of an
    // already-rejected oversized message must never be reassembled into a truncated "complete"
    // payload once the buffer has been reset mid-message.
    private boolean discardingOversizedBinaryMessage = false;
    private boolean discardingOversizedTextMessage = false;

    /**
     * @param errorResponseHandler receives {@code (errorCode, errorMessage)} of every JSON error response
     */
    public AngelOneWebSocketFrameListener(
            WebSocketConnection connection,
            HeartbeatMonitor heartbeatMonitor,
            Runnable onClosedCallback,
            RustFrameForwardingBridge rustForwardingBridge,
            BiConsumer<String, String> errorResponseHandler,
            AtomicLong unforwardedFrames
    ) {
        this(connection, heartbeatMonitor, onClosedCallback, rustForwardingBridge, errorResponseHandler,
                unforwardedFrames, null);
    }

    public AngelOneWebSocketFrameListener(
            WebSocketConnection connection,
            HeartbeatMonitor heartbeatMonitor,
            Runnable onClosedCallback,
            RustFrameForwardingBridge rustForwardingBridge,
            BiConsumer<String, String> errorResponseHandler,
            AtomicLong unforwardedFrames,
            MarketDataMetricsFacade metrics
    ) {
        this.connection = connection;
        this.heartbeatMonitor = heartbeatMonitor;
        this.onClosedCallback = onClosedCallback;
        this.rustForwardingBridge = rustForwardingBridge;
        this.errorResponseHandler = errorResponseHandler;
        this.unforwardedFrames = unforwardedFrames;
        this.metrics = metrics;
    }

    @Override
    public void onOpen(WebSocket webSocket) {
        log.info("Angel One WebSocket transport channel OPENED for {}", connection.getConnectionId());
        connection.setSocket(webSocket);
        webSocket.request(1);
    }

    @Override
    public CompletionStage<?> onBinary(WebSocket webSocket, ByteBuffer data, boolean last) {
        int length = data.remaining();
        if (length > 0) {
            if (discardingOversizedBinaryMessage) {
                if (metrics != null) {
                    metrics.incrementOversizedFramesRejected(PROVIDER_ID, "discarded_tail_after_overflow");
                }
            } else if (fragmentBuffer.size() + length > MAX_WEBSOCKET_MESSAGE_SIZE) {
                log.error("Angel One WebSocket fragmented message exceeded {} bytes on [{}]. Discarding message (protocol rejection, bounded memory protection).",
                        MAX_WEBSOCKET_MESSAGE_SIZE, connection.getConnectionId());
                if (metrics != null) {
                    metrics.incrementOversizedFramesRejected(PROVIDER_ID, "size_limit_exceeded");
                }
                fragmentBuffer.reset();
                discardingOversizedBinaryMessage = true;
            } else {
                byte[] chunk = new byte[length];
                data.get(chunk);
                fragmentBuffer.writeBytes(chunk);
            }
        }

        if (last) {
            boolean wasDiscarding = discardingOversizedBinaryMessage;
            discardingOversizedBinaryMessage = false;
            byte[] completePayload = fragmentBuffer.toByteArray();
            fragmentBuffer.reset();
            if (!wasDiscarding && completePayload.length > 0) {
                handleCompleteMessage(completePayload);
            }
        }

        webSocket.request(1);
        return null;
    }

    private void handleCompleteMessage(byte[] completePayload) {
        connection.recordFrame(completePayload.length);
        heartbeatMonitor.recordActivity(connection.getConnectionId());

        String connectionId = connection.getConnectionId().value();
        boolean forwarded = rustForwardingBridge != null
                && rustForwardingBridge.tryForward(completePayload, connectionId, PROVIDER_ID);
        if (!forwarded) {
            // No Java Angel One decoder exists and the Java ingestion decoder is Kite-only, so a
            // frame the sidecar cannot take is counted and dropped - never handed to Kite/Dhan paths.
            long dropped = unforwardedFrames.incrementAndGet();
            if (dropped == 1 || dropped % UNFORWARDED_LOG_EVERY == 0) {
                log.warn("Angel One frame not forwarded (Rust sidecar unavailable); {} Angel One frames dropped so far on [{}]",
                        dropped, connection.getConnectionId());
            }
        }
    }

    @Override
    public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
        connection.recordActivity();
        heartbeatMonitor.recordActivity(connection.getConnectionId());
        if (!discardingOversizedTextMessage && textBuffer.length() + data.length() > MAX_WEBSOCKET_MESSAGE_SIZE) {
            log.error("Angel One WebSocket text message exceeded {} bytes on [{}]. Discarding message (protocol rejection, bounded memory protection).",
                    MAX_WEBSOCKET_MESSAGE_SIZE, connection.getConnectionId());
            if (metrics != null) {
                metrics.incrementOversizedFramesRejected(PROVIDER_ID, "size_limit_exceeded");
            }
            textBuffer.setLength(0);
            discardingOversizedTextMessage = true;
        } else if (discardingOversizedTextMessage) {
            if (metrics != null) {
                metrics.incrementOversizedFramesRejected(PROVIDER_ID, "discarded_tail_after_overflow");
            }
        } else {
            textBuffer.append(data);
        }
        if (last) {
            boolean wasDiscarding = discardingOversizedTextMessage;
            discardingOversizedTextMessage = false;
            String message = textBuffer.toString();
            textBuffer.setLength(0);
            if (!wasDiscarding) {
                handleText(message);
            }
        }
        webSocket.request(1);
        return null;
    }

    private void handleText(String message) {
        String trimmed = message.trim();
        if (PONG.equalsIgnoreCase(trimmed)) {
            log.trace("Angel One heartbeat pong on [{}]", connection.getConnectionId());
            return;
        }
        try {
            JsonNode root = JSON.readTree(trimmed);
            if (root != null && root.has("errorCode")) {
                String code = root.path("errorCode").asText("");
                String text = root.path("errorMessage").asText("");
                log.error("Angel One error response on [{}]: correlationID='{}', errorCode={}, errorMessage='{}'",
                        connection.getConnectionId(), root.path("correlationID").asText(""), code, text);
                errorResponseHandler.accept(code, text);
                return;
            }
        } catch (Exception notJson) {
            // fall through to the generic log below
        }
        log.info("Angel One WebSocket text frame received on [{}]: {}", connection.getConnectionId(), trimmed);
    }

    @Override
    public CompletionStage<?> onPing(WebSocket webSocket, ByteBuffer message) {
        connection.recordActivity();
        heartbeatMonitor.recordActivity(connection.getConnectionId());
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
        log.warn("Angel One WebSocket channel CLOSED by remote server on [{}]: status={}, reason='{}'",
                connection.getConnectionId(), statusCode, reason);
        fragmentBuffer.reset();
        textBuffer.setLength(0);
        discardingOversizedBinaryMessage = false;
        discardingOversizedTextMessage = false;
        onClosedCallback.run();
        return null;
    }

    @Override
    public void onError(WebSocket webSocket, Throwable error) {
        log.error("Angel One WebSocket transport error on channel [{}]", connection.getConnectionId(), error);
        fragmentBuffer.reset();
        textBuffer.setLength(0);
        discardingOversizedBinaryMessage = false;
        discardingOversizedTextMessage = false;
        onClosedCallback.run();
    }
}
