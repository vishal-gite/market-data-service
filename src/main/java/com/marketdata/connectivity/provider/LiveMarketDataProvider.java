package com.marketdata.connectivity.provider;

/**
 * Generic contract every live market-data provider adapter implements.
 *
 * <p>This interface is the single point of contact the core pipeline uses to interact
 * with a live broker/data-vendor integration. It intentionally says nothing about any
 * specific provider's authentication flow, wire protocol, or SDK — those details live
 * entirely inside each adapter (e.g. {@link KiteLiveMarketDataProvider}).</p>
 *
 * <p>Adding a new live provider means writing a new Spring-managed
 * {@code @Component} that implements this interface and reports its own
 * {@link #providerId()} and {@link #capabilities()}. {@link LiveProviderRegistry}
 * discovers every such bean automatically via constructor injection of
 * {@code List<LiveMarketDataProvider>} — no core enum, switch statement, or static map
 * needs to change.</p>
 */
public interface LiveMarketDataProvider extends ProviderHealthProvider, ProviderRateLimitPolicy {

    /**
     * Stable, lowercase identifier for this provider (e.g. {@code "kite"}). Must be
     * unique across every registered {@link LiveMarketDataProvider} bean;
     * {@link LiveProviderRegistry} fails startup if two providers report the same id.
     */
    @Override
    String providerId();

    /** Whether this provider is currently enabled by configuration. */
    boolean isEnabled();

    /**
     * Self-reported capabilities of this adapter. Must reflect what is actually
     * implemented and verified today — never a speculative or aspirational value.
     */
    ProviderCapabilities capabilities();
}
