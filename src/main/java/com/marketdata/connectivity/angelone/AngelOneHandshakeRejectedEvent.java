package com.marketdata.connectivity.angelone;

import com.marketdata.connectivity.model.ConnectionIdentifier;

/**
 * Published when the Angel One WebSocket upgrade is rejected with HTTP 401. Per the official
 * WebSocket Streaming 2.0 docs, invalid Authorization/x-api-key/x-client-code/x-feed-token
 * headers fail the handshake with 401 and an {@code x-error-message} response header. The
 * connection manager reacts by discarding the cached session so the next reconnect logs in
 * again (feed tokens expire at midnight IST).
 *
 * @param errorMessage value of the {@code x-error-message} response header, or empty
 */
public record AngelOneHandshakeRejectedEvent(ConnectionIdentifier connectionId, int statusCode, String errorMessage) {
}
