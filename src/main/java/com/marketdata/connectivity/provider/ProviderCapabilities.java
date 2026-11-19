package com.marketdata.connectivity.provider;

import java.util.Set;

/**
 * Self-reported capabilities of a single live or historical provider adapter.
 *
 * <p>Every field here must reflect a <b>verified</b> statement about what the
 * declaring adapter actually implements today. Capabilities are produced by each
 * adapter's own {@link LiveMarketDataProvider#capabilities()} method — there is no
 * central hardcoded table. Never return a {@code true} value speculatively;
 * subscription planning and provider selection logic trusts this record.</p>
 *
 * @param providerId               stable, lowercase identifier of the declaring provider
 * @param liveMarketDataSupported  true only if a working, tested live WebSocket adapter
 *                                 exists in this repository today
 * @param historicalDataSupported  true only if a working, tested historical REST client
 *                                 exists in this repository today
 * @param instrumentMasterSupported true if this repository can download/parse this
 *                                  provider's instrument master
 * @param supportedExchanges       exchanges this provider's live/historical adapter (if
 *                                 any) actually targets
 * @param maxWebsocketConnections  documented or configured maximum concurrent
 *                                 WebSocket connections per account (0 if unknown/NA)
 * @param maxTokensPerConnection   documented or configured maximum subscribed
 *                                 instruments per connection (0 if unknown/NA)
 * @param maxDepthLevels           maximum order-book depth levels the adapter can
 *                                 request/parse (0 if depth is not implemented)
 * @param notes                    short human-readable caveat, e.g. why a capability is
 *                                 false today (missing fixtures, no sandbox access, etc.)
 */
public record ProviderCapabilities(
        String providerId,
        boolean liveMarketDataSupported,
        boolean historicalDataSupported,
        boolean instrumentMasterSupported,
        Set<String> supportedExchanges,
        int maxWebsocketConnections,
        int maxTokensPerConnection,
        int maxDepthLevels,
        String notes
) {
}
