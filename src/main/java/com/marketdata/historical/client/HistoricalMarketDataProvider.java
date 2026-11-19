package com.marketdata.historical.client;

/**
 * Generic, provider-neutral historical market-data contract.
 *
 * <p>Any historical provider adapter (Kite, Dhan, or a future broker) implements this
 * interface directly. Generic core code (scheduling, backfill orchestration, EOD
 * reconciliation) must depend only on this type — never on a provider-specific
 * interface or class — so that adding a new historical provider never requires
 * touching core business logic, only adding a new {@code @Component} implementing
 * this contract and gating it with {@code @ConditionalOnProperty} on
 * {@code marketdata.provider.historical-selection}.</p>
 *
 * <p>This interface replaces the former {@code KiteHistoricalClient} interface, which
 * was Kite-named despite being implemented by both the Kite and Dhan historical
 * adapters — a real accidental coupling identified and corrected in this session.</p>
 */
public interface HistoricalMarketDataProvider extends HistoricalDataProvider {

    /**
     * Whether this provider's historical market-data entitlement is currently active
     * (e.g. a Kite Connect historical API subscription, or a Dhan account's historical
     * data permission). Generic core code uses this to skip/short-circuit historical
     * work for a provider that is configured but not currently entitled, without
     * needing to know which provider it is.
     */
    boolean isEntitlementActive();
}
