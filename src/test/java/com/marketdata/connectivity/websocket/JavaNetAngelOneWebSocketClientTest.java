package com.marketdata.connectivity.websocket;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.auth.service.AngelOneSession;
import com.marketdata.config.application.ApplicationProperties.AngelOneSubscriptionMode;
import com.marketdata.connectivity.angelone.AngelOneConnectionStateManager;
import com.marketdata.connectivity.angelone.AngelOneExchangeType;
import com.marketdata.connectivity.angelone.AngelOneHandshakeRejectedEvent;
import com.marketdata.connectivity.angelone.AngelOneInstrumentKey;
import com.marketdata.connectivity.angelone.AngelOneTestProperties;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.model.ConnectionState;
import com.marketdata.connectivity.rust.RustFrameForwardingBridge;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.context.ApplicationEventPublisher;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.net.http.WebSocketHandshakeException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class JavaNetAngelOneWebSocketClientTest {

    private static final AngelOneSession SESSION = new AngelOneSession("jwt-x", "refresh-x", "feed-x",
            Instant.EPOCH, Instant.MAX);

    private final ObjectMapper mapper = new ObjectMapper();
    private final HttpClient httpClient = mock(HttpClient.class);
    private final WebSocket.Builder builder = mock(WebSocket.Builder.class);
    private final WebSocket socket = mock(WebSocket.class);
    private final AngelOneConnectionStateManager stateManager = mock(AngelOneConnectionStateManager.class);
    private final ApplicationEventPublisher eventPublisher = mock(ApplicationEventPublisher.class);
    private final ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
    private final WebSocketConnection connection = new WebSocketConnection(ConnectionIdentifier.of("ANGEL_ONE_WS_CONN_0"));

    private JavaNetAngelOneWebSocketClient client() {
        return new JavaNetAngelOneWebSocketClient(httpClient, mock(HeartbeatMonitor.class), stateManager,
                mock(RustFrameForwardingBridge.class), eventPublisher, mock(MarketDataMetricsFacade.class),
                AngelOneTestProperties.liveEnabled(), scheduler);
    }

    private void stubBuilder(CompletableFuture<WebSocket> result) {
        when(httpClient.newWebSocketBuilder()).thenReturn(builder);
        when(builder.connectTimeout(any())).thenReturn(builder);
        when(builder.header(anyString(), anyString())).thenReturn(builder);
        when(builder.buildAsync(any(), any())).thenReturn(result);
        when(socket.sendText(any(), anyBoolean())).thenReturn(CompletableFuture.completedFuture(socket));
    }

    @Test
    void authHeadersFollowDocumentedUpgradeHeaders() {
        Map<String, String> headers = JavaNetAngelOneWebSocketClient.buildAuthHeaders(SESSION, "api-key", "T12345");

        assertEquals(Map.of(
                "Authorization", "Bearer jwt-x",
                "x-api-key", "api-key",
                "x-client-code", "T12345",
                "x-feed-token", "feed-x"), headers);
    }

    @Test
    void subscribeMessageMatchesDocumentedJsonShape() throws Exception {
        List<String> messages = JavaNetAngelOneWebSocketClient.buildRequestMessages(1, AngelOneSubscriptionMode.QUOTE,
                List.of(new AngelOneInstrumentKey(AngelOneExchangeType.NSE_CM, 2885),
                        new AngelOneInstrumentKey(AngelOneExchangeType.NSE_FO, 35213),
                        new AngelOneInstrumentKey(AngelOneExchangeType.NSE_CM, 1594),
                        new AngelOneInstrumentKey(AngelOneExchangeType.NSE_CM, 2885)),
                () -> "abc1234567");

        assertEquals(1, messages.size());
        assertEquals(mapper.readTree("""
                {"correlationID":"abc1234567","action":1,"params":{"mode":2,"tokenList":[
                  {"exchangeType":1,"tokens":["2885","1594"]},
                  {"exchangeType":2,"tokens":["35213"]}]}}
                """), mapper.readTree(messages.getFirst()));
    }

    @Test
    void largeRequestsAreChunkedAtFiftyTokensPerMessage() throws Exception {
        List<AngelOneInstrumentKey> keys = IntStream.range(0, 120)
                .mapToObj(i -> new AngelOneInstrumentKey(AngelOneExchangeType.MCX_FO, 400000 + i))
                .toList();
        AtomicInteger ids = new AtomicInteger();

        List<String> messages = JavaNetAngelOneWebSocketClient.buildRequestMessages(0, AngelOneSubscriptionMode.SNAP_QUOTE,
                keys, () -> "id" + ids.incrementAndGet());

        assertEquals(3, messages.size());
        int[] expected = {50, 50, 20};
        for (int i = 0; i < messages.size(); i++) {
            JsonNode node = mapper.readTree(messages.get(i));
            assertEquals(0, node.get("action").asInt());
            assertEquals(3, node.at("/params/mode").asInt());
            assertEquals("id" + (i + 1), node.get("correlationID").asText());
            assertEquals(5, node.at("/params/tokenList/0/exchangeType").asInt());
            assertEquals(expected[i], node.at("/params/tokenList/0/tokens").size());
        }
        assertEquals(50, AngelOneWebSocketClient.MAX_TOKENS_PER_MESSAGE);
    }

    @Test
    void correlationIdsAreTenCharacters() {
        JavaNetAngelOneWebSocketClient client = client();
        String first = client.nextCorrelationId();
        assertEquals(JavaNetAngelOneWebSocketClient.CORRELATION_ID_LENGTH, first.length());
        assertNotEquals(first, client.nextCorrelationId());
    }

    @Test
    @SuppressWarnings({"unchecked", "rawtypes"})
    void connectSendsAuthHeadersAndStartsTenSecondPingHeartbeatUntilDisconnect() {
        stubBuilder(CompletableFuture.completedFuture(socket));
        ScheduledFuture future = mock(ScheduledFuture.class);
        when(scheduler.scheduleAtFixedRate(any(), anyLong(), anyLong(), any())).thenReturn(future);
        when(socket.sendClose(anyInt(), anyString())).thenReturn(CompletableFuture.completedFuture(socket));
        JavaNetAngelOneWebSocketClient client = client();

        client.connect(connection, SESSION, "api-key", "T12345").join();

        verify(builder).header("Authorization", "Bearer jwt-x");
        verify(builder).header("x-feed-token", "feed-x");
        verify(builder).buildAsync(eq(URI.create("wss://smartapisocket.example.test/smart-stream")), any());
        verify(stateManager).transitionState(eq(connection), eq(ConnectionState.CONNECTED), anyString());
        ArgumentCaptor<Runnable> heartbeat = ArgumentCaptor.forClass(Runnable.class);
        verify(scheduler).scheduleAtFixedRate(heartbeat.capture(), eq(10_000L), eq(10_000L), eq(TimeUnit.MILLISECONDS));
        assertTrue(client.isHeartbeatActive(connection.getConnectionId()));

        connection.setState(ConnectionState.CONNECTED);
        heartbeat.getValue().run();
        verify(socket).sendText("ping", true);

        client.disconnect(connection, 1000, "bye").join();
        verify(future).cancel(false);
        assertFalse(client.isHeartbeatActive(connection.getConnectionId()));
    }

    @Test
    void heartbeatTaskSkipsWhenNotConnected() {
        JavaNetAngelOneWebSocketClient client = client();
        connection.setSocket(socket);
        assertThrows(IllegalStateException.class, () -> client.sendHeartbeat(connection));
        verify(socket, never()).sendText(any(), anyBoolean());
    }

    @Test
    void sendSubscribeDispatchesChunkedMessagesOnConnectedSocket() {
        when(socket.sendText(any(), anyBoolean())).thenReturn(CompletableFuture.completedFuture(socket));
        connection.setSocket(socket);
        connection.setState(ConnectionState.CONNECTED);
        List<AngelOneInstrumentKey> keys = IntStream.range(0, 51)
                .mapToObj(i -> new AngelOneInstrumentKey(AngelOneExchangeType.NSE_CM, 1000 + i))
                .toList();

        client().sendSubscribe(connection, AngelOneSubscriptionMode.LTP, keys);

        verify(socket, times(2)).sendText(contains("\"action\":1"), eq(true));
    }

    @Test
    void unauthorizedHandshakePublishesRejectionAndFailsConnection() {
        @SuppressWarnings("unchecked")
        HttpResponse<Object> response = mock(HttpResponse.class);
        when(response.statusCode()).thenReturn(401);
        when(response.headers()).thenReturn(HttpHeaders.of(
                Map.of("x-error-message", List.of("Invalid Feed Token")), (a, b) -> true));
        stubBuilder(CompletableFuture.failedFuture(
                new CompletionException(new WebSocketHandshakeException(response))));
        JavaNetAngelOneWebSocketClient client = client();

        CompletableFuture<Void> result = client.connect(connection, SESSION, "api-key", "T12345");

        assertThrows(CompletionException.class, result::join);
        verify(eventPublisher).publishEvent(
                new AngelOneHandshakeRejectedEvent(connection.getConnectionId(), 401, "Invalid Feed Token"));
        verify(stateManager).transitionState(eq(connection), eq(ConnectionState.FAILED), anyString());
        verifyNoInteractions(scheduler);
    }

    @Test
    void connectWithoutCredentialsFailsFast() {
        CompletableFuture<Void> result = client().connect(connection, SESSION, "", "T12345");
        assertTrue(result.isCompletedExceptionally());
        verifyNoInteractions(httpClient);
    }

    @Test
    void findHandshakeExceptionWalksCauseChain() {
        @SuppressWarnings("unchecked")
        HttpResponse<Object> response = mock(HttpResponse.class);
        WebSocketHandshakeException handshake = new WebSocketHandshakeException(response);

        assertSame(handshake, JavaNetAngelOneWebSocketClient.findHandshakeException(
                new CompletionException(new RuntimeException(handshake))).orElseThrow());
        assertTrue(JavaNetAngelOneWebSocketClient.findHandshakeException(new RuntimeException("x")).isEmpty());
    }
}
