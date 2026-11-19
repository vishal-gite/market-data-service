package com.marketdata.connectivity.provider;

/**
 * Broker-agnostic rate-limit policy.
 *
 * <p>Values must come from each provider's own validated configuration or documented
 * limits, never from guessing. {@link KiteLiveMarketDataProvider} sources its values
 * from {@code ApplicationProperties.Kite} ({@code historicalMaxRequestsPerSecond},
 * {@code maxTokensPerConnection}, {@code maxWebsocketConnections}), which are the
 * actual bounds enforced today by Kite's historical REST throttle and WebSocket
 * connection manager.</p>
 */
public interface ProviderRateLimitPolicy {

    String providerId();

    int maxRequestsPerSecond();

    /** Maximum instrument subscriptions allowed per single connection (0 if unknown/NA). */
    int maxSubscribedInstrumentsPerConnection();

    int maxConcurrentConnections();
}
