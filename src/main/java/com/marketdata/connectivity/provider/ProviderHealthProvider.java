package com.marketdata.connectivity.provider;

/**
 * Broker-agnostic health signal.
 *
 * <p>Every live provider adapter answers "am I connected, authenticated and receiving
 * data right now?" without the caller needing to know which provider it is. This
 * contract is wired to real data: {@link KiteLiveMarketDataProvider} delegates directly
 * to {@code WebSocketConnectionManager} / {@code ConnectionHealthMonitor} /
 * the broker session client rather than returning fabricated or static values.</p>
 */
public interface ProviderHealthProvider {

    /** Stable, lowercase provider identifier (e.g. {@code "kite"}). */
    String providerId();

    boolean isConnected();

    boolean isAuthenticated();

    /** Milliseconds since the last successfully processed market-data frame, or -1 if unknown. */
    long millisSinceLastFrame();
}
