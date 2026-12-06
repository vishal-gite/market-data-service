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

    /**
     * The actual {@link com.marketdata.instrument.canonical.ProviderName} this adapter
     * speaks for. Part 1 / Task 1.3: callers that create a durable {@code
     * historical_backfill_jobs} row must capture this value AT JOB-SUBMISSION TIME and
     * persist it on the job, rather than re-reading {@code
     * marketdata.provider.historical-selection} from current configuration when later
     * building a dataset manifest — the active provider can change after the job ran,
     * and an already-completed job must keep the provenance of the provider that
     * actually produced its data.
     */
    com.marketdata.instrument.canonical.ProviderName providerName();
}
