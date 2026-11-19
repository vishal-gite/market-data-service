package com.marketdata.connectivity.websocket;

import com.marketdata.auth.service.AngelOneSession;
import com.marketdata.config.application.ApplicationProperties.AngelOneSubscriptionMode;
import com.marketdata.connectivity.angelone.AngelOneInstrumentKey;
import com.marketdata.connectivity.connection.WebSocketConnection;

import java.time.Duration;
import java.util.Collection;
import java.util.concurrent.CompletableFuture;

/**
 * Client for the Angel One SmartAPI WebSocket Streaming 2.0 feed.
 *
 * <p>Protocol source: official docs https://smartapi.angelbroking.com/docs/WebSocket2
 * ("WebSocket Streaming 2.0"), cross-checked against Angel One's official Python SDK
 * ({@code angel-one/smartapi-python}, {@code SmartApi/smartWebSocketV2.py}). Connect URL
 * {@code wss://smartapisocket.angelone.in/smart-stream}, authenticated by the upgrade-request
 * headers {@code Authorization}, {@code x-api-key}, {@code x-client-code}, {@code x-feed-token};
 * JSON subscribe/unsubscribe requests ({@code action} 1/0); binary Little Endian responses.
 * The client must send the text {@code "ping"} (docs: at least every 30 s; the SDK uses 10 s) and
 * the server answers {@code "pong"}. Up to 3 connections per client code and 1000 token
 * subscriptions per session are documented.</p>
 */
public interface AngelOneWebSocketClient {

    /**
     * Self-imposed cap on tokens per subscribe/unsubscribe message. Angel One documents NO
     * per-message limit (only the 1000-subscription session quota); 50 is a conservative choice.
     */
    int MAX_TOKENS_PER_MESSAGE = 50;

    /** Heartbeat period: the official SDK's 10 s, well inside the documented 30 s requirement. */
    Duration HEARTBEAT_INTERVAL = Duration.ofSeconds(10);

    CompletableFuture<Void> connect(WebSocketConnection connection, AngelOneSession session, String apiKey, String clientCode);

    CompletableFuture<Void> disconnect(WebSocketConnection connection, int statusCode, String reason);

    void sendSubscribe(WebSocketConnection connection, AngelOneSubscriptionMode mode, Collection<AngelOneInstrumentKey> instruments);

    void sendUnsubscribe(WebSocketConnection connection, AngelOneSubscriptionMode mode, Collection<AngelOneInstrumentKey> instruments);

    /** Sends the literal text heartbeat {@code "ping"}. */
    void sendHeartbeat(WebSocketConnection connection);
}
