package com.marketdata.connectivity.websocket;

import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.rust.RustFrameForwardingBridge;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import org.junit.jupiter.api.Test;

import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

class AngelOneWebSocketFrameListenerTest {

    /** 51-byte LTP packet per the documented layout: mode, exchangeType, 25-byte token, seq, exch ts, LTP (LE). */
    private static final byte[] LTP_PACKET = ltpPacket();

    private final WebSocketConnection connection = new WebSocketConnection(ConnectionIdentifier.of("ANGEL_ONE_WS_CONN_0"));
    private final HeartbeatMonitor heartbeatMonitor = mock(HeartbeatMonitor.class);
    private final RustFrameForwardingBridge bridge = mock(RustFrameForwardingBridge.class);
    private final WebSocket webSocket = mock(WebSocket.class);
    private final List<String> errors = new ArrayList<>();
    private final AtomicLong unforwarded = new AtomicLong();
    private int closedCallbacks;

    private static byte[] ltpPacket() {
        ByteBuffer buffer = ByteBuffer.allocate(51).order(ByteOrder.LITTLE_ENDIAN);
        buffer.put((byte) 1).put((byte) 1);
        byte[] token = new byte[25];
        byte[] digits = "2885".getBytes(StandardCharsets.US_ASCII);
        System.arraycopy(digits, 0, token, 0, digits.length);
        buffer.put(token);
        buffer.putLong(42L).putLong(1_700_000_000_000L).putLong(123_450L);
        return buffer.array();
    }

    private AngelOneWebSocketFrameListener listener(RustFrameForwardingBridge forwardingBridge) {
        return new AngelOneWebSocketFrameListener(connection, heartbeatMonitor, () -> closedCallbacks++,
                forwardingBridge, (code, message) -> errors.add(code + ":" + message), unforwarded);
    }

    @Test
    void forwardsCompleteBinaryMessageToRustBridgeWithAngelOneProviderId() {
        when(bridge.tryForward(any(), anyString(), anyString())).thenReturn(true);

        listener(bridge).onBinary(webSocket, ByteBuffer.wrap(LTP_PACKET), true);

        verify(bridge).tryForward(eq(LTP_PACKET), eq("ANGEL_ONE_WS_CONN_0"), eq("angel_one"));
        verify(heartbeatMonitor).recordActivity(connection.getConnectionId());
        verify(webSocket).request(1);
        assertEquals(1, connection.getTotalFramesReceived());
        assertEquals(0, unforwarded.get());
        assertEquals("angel_one", AngelOneWebSocketFrameListener.PROVIDER_ID);
    }

    @Test
    void reassemblesFragmentsBeforeForwarding() {
        when(bridge.tryForward(any(), anyString(), anyString())).thenReturn(true);
        AngelOneWebSocketFrameListener listener = listener(bridge);

        listener.onBinary(webSocket, ByteBuffer.wrap(LTP_PACKET, 0, 20), false);
        listener.onBinary(webSocket, ByteBuffer.wrap(LTP_PACKET, 20, LTP_PACKET.length - 20), true);

        verify(bridge, times(1)).tryForward(eq(LTP_PACKET), eq("ANGEL_ONE_WS_CONN_0"), eq("angel_one"));
        assertEquals(1, connection.getTotalFramesReceived());
    }

    @Test
    void unforwardedFramesAreCountedAndDroppedWithoutFallback() {
        when(bridge.tryForward(any(), anyString(), anyString())).thenReturn(false);
        AngelOneWebSocketFrameListener listener = listener(bridge);

        listener.onBinary(webSocket, ByteBuffer.wrap(LTP_PACKET), true);
        listener.onBinary(webSocket, ByteBuffer.wrap(LTP_PACKET), true);

        assertEquals(2, unforwarded.get());
        assertTrue(errors.isEmpty());
    }

    @Test
    void nullBridgeCountsFramesAsUnforwarded() {
        listener(null).onBinary(webSocket, ByteBuffer.wrap(LTP_PACKET), true);

        assertEquals(1, unforwarded.get());
    }

    @Test
    void pongTextIsHeartbeatOnlyAndNeverForwarded() {
        listener(bridge).onText(webSocket, "pong", true);

        verify(bridge, never()).tryForward(any(), anyString(), anyString());
        verify(heartbeatMonitor).recordActivity(connection.getConnectionId());
        assertEquals(0, connection.getTotalFramesReceived());
        assertTrue(errors.isEmpty());
    }

    @Test
    void jsonErrorResponseIsReportedAndNotTreatedAsMarketData() {
        AngelOneWebSocketFrameListener listener = listener(bridge);

        listener.onText(webSocket, "{\"correlationID\":\"ao00000001\",", false);
        listener.onText(webSocket, "\"errorCode\":\"E1002\",\"errorMessage\":\"Subscription limit exceeded\"}", true);

        assertEquals(List.of("E1002:Subscription limit exceeded"), errors);
        verify(bridge, never()).tryForward(any(), anyString(), anyString());
        assertEquals(0, connection.getTotalFramesReceived());
    }

    @Test
    void otherTextFramesAreNotTreatedAsMarketData() {
        AngelOneWebSocketFrameListener listener = listener(bridge);
        listener.onText(webSocket, "{\"note\":\"x\"}", true);
        listener.onText(webSocket, "not json", true);

        verify(bridge, never()).tryForward(any(), anyString(), anyString());
        assertTrue(errors.isEmpty());
        assertEquals(0, connection.getTotalFramesReceived());
    }

    @Test
    void closeAndErrorInvokeClosedCallback() {
        AngelOneWebSocketFrameListener listener = listener(bridge);
        listener.onClose(webSocket, 1006, "gone");
        listener.onError(webSocket, new RuntimeException("boom"));

        assertEquals(2, closedCallbacks);
    }

    @Test
    void oversizedFragmentedBinaryMessageIsRejectedAndTrailingFragmentsNeverReassembled() {
        MarketDataMetricsFacade metrics = mock(MarketDataMetricsFacade.class);
        AngelOneWebSocketFrameListener listener = new AngelOneWebSocketFrameListener(connection, heartbeatMonitor,
                () -> closedCallbacks++, bridge, (code, message) -> errors.add(code + ":" + message), unforwarded, metrics);

        // First fragment pushes the buffer past the 64 KiB limit -> rejected, buffer reset.
        listener.onBinary(webSocket, ByteBuffer.wrap(new byte[70_000]), false);
        // Trailing fragments of the SAME oversized message must be silently discarded.
        listener.onBinary(webSocket, ByteBuffer.wrap(new byte[100]), false);
        // The eventual "last" fragment must not be reassembled into a truncated "complete" frame.
        listener.onBinary(webSocket, ByteBuffer.wrap(new byte[50]), true);

        verify(bridge, never()).tryForward(any(), anyString(), anyString());
        verify(metrics).incrementOversizedFramesRejected("angel_one", "size_limit_exceeded");
        verify(metrics, times(2)).incrementOversizedFramesRejected("angel_one", "discarded_tail_after_overflow");

        // A genuinely new, correctly sized message after the discard must still be processed normally.
        when(bridge.tryForward(any(), anyString(), anyString())).thenReturn(true);
        listener.onBinary(webSocket, ByteBuffer.wrap(LTP_PACKET), true);

        verify(bridge, times(1)).tryForward(eq(LTP_PACKET), eq("ANGEL_ONE_WS_CONN_0"), eq("angel_one"));
    }

    @Test
    void oversizedTextMessageIsRejectedAndTrailingFragmentsNeverReassembled() {
        MarketDataMetricsFacade metrics = mock(MarketDataMetricsFacade.class);
        AngelOneWebSocketFrameListener listener = new AngelOneWebSocketFrameListener(connection, heartbeatMonitor,
                () -> closedCallbacks++, bridge, (code, message) -> errors.add(code + ":" + message), unforwarded, metrics);

        String oversizedChunk = "x".repeat(70_000);
        listener.onText(webSocket, oversizedChunk, false);
        listener.onText(webSocket, "trailing-middle", false);
        listener.onText(webSocket, "trailing-last", true);

        verify(metrics).incrementOversizedFramesRejected("angel_one", "size_limit_exceeded");
        verify(metrics, times(2)).incrementOversizedFramesRejected("angel_one", "discarded_tail_after_overflow");
        assertTrue(errors.isEmpty());

        // A genuinely new text message after the discard must still be processed normally.
        listener.onText(webSocket, "{\"note\":\"x\"}", true);
        assertTrue(errors.isEmpty());
        assertEquals(0, connection.getTotalFramesReceived());
    }
}
