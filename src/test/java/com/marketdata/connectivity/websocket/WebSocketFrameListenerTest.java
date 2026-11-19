package com.marketdata.connectivity.websocket;

import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.ingestion.service.MarketDataIngestionService;
import com.marketdata.observability.health.WebSocketLivenessHealthIndicator;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import org.junit.jupiter.api.Test;

import java.net.http.WebSocket;
import java.nio.ByteBuffer;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

class WebSocketFrameListenerTest {

    @Test
    void forwardsOneByteBinaryHeartbeatToIngestionWithoutTreatingTextAsMarketData() {
        WebSocketConnection connection = new WebSocketConnection(ConnectionIdentifier.primary());
        MarketDataIngestionService ingestion = mock(MarketDataIngestionService.class);
        HeartbeatMonitor heartbeatMonitor = mock(HeartbeatMonitor.class);
        WebSocketLivenessHealthIndicator liveness = mock(WebSocketLivenessHealthIndicator.class);
        WebSocket webSocket = mock(WebSocket.class);
        WebSocketFrameListener listener =
                new WebSocketFrameListener(connection, ingestion, heartbeatMonitor, liveness, () -> {});

        listener.onBinary(webSocket, ByteBuffer.wrap(new byte[]{0}), true);
        listener.onText(webSocket, "control", true);

        verify(ingestion).handleIncomingBinaryFrame(eq(new byte[]{0}), eq("WS_CONN_0"));
        verify(heartbeatMonitor, org.mockito.Mockito.times(2)).recordActivity(connection.getConnectionId());
        verify(liveness).recordPacketReceived();
        verify(ingestion, never()).handleIncomingBinaryFrame(eq("control".getBytes()), any());
        verify(webSocket, org.mockito.Mockito.times(2)).request(1);
        org.junit.jupiter.api.Assertions.assertEquals(1, connection.getTotalFramesReceived());
    }

    @Test
    void oversizedFragmentedMessageIsRejectedAndTrailingFragmentsNeverReassembled() {
        WebSocketConnection connection = new WebSocketConnection(ConnectionIdentifier.primary());
        MarketDataIngestionService ingestion = mock(MarketDataIngestionService.class);
        HeartbeatMonitor heartbeatMonitor = mock(HeartbeatMonitor.class);
        WebSocketLivenessHealthIndicator liveness = mock(WebSocketLivenessHealthIndicator.class);
        MarketDataMetricsFacade metrics = mock(MarketDataMetricsFacade.class);
        WebSocket webSocket = mock(WebSocket.class);
        WebSocketFrameListener listener = new WebSocketFrameListener(
                connection, ingestion, heartbeatMonitor, liveness, () -> {}, null, metrics);

        // First fragment pushes the buffer past the 64 KiB limit -> rejected, buffer reset.
        listener.onBinary(webSocket, ByteBuffer.wrap(new byte[70_000]), false);
        // Trailing fragments of the SAME oversized message must be silently discarded.
        listener.onBinary(webSocket, ByteBuffer.wrap(new byte[100]), false);
        // The eventual "last" fragment must not be reassembled into a truncated "complete" frame.
        listener.onBinary(webSocket, ByteBuffer.wrap(new byte[50]), true);

        verify(ingestion, never()).handleIncomingBinaryFrame(any(), any());
        verify(metrics).incrementOversizedFramesRejected("kite", "size_limit_exceeded");
        verify(metrics, times(2)).incrementOversizedFramesRejected("kite", "discarded_tail_after_overflow");

        // A genuinely new, correctly sized message after the discard must still be processed
        // normally, proving the discard-state resets correctly on "last".
        listener.onBinary(webSocket, ByteBuffer.wrap(new byte[]{9}), true);

        verify(ingestion).handleIncomingBinaryFrame(eq(new byte[]{9}), eq("WS_CONN_0"));
    }
}
