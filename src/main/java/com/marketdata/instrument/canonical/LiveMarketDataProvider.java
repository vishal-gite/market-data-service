package com.marketdata.instrument.canonical;

import org.springframework.stereotype.Component;

/**
 * Single authoritative source of "which provider produced this live tick/candle".
 *
 * <p>Per the documented operator policy (see
 * {@code docs/S1_CONFIGURATION_REFERENCE.md}: "{@code marketdata.provider.historicalSelection}
 * ... does not control live broker (always Kite)"), exactly one broker is ever live at a time
 * today, and {@code marketdata.provider.historicalSelection} intentionally governs only the
 * historical-ingestion provider, never the live broker. Activating a second live broker (e.g.
 * DhanHQ) remains an explicit, separate, owner-approved decision -- this class does not change
 * that policy and must never be used to silently enable it.
 *
 * <p>Previously, every generic live-path processing component (correction publishing,
 * persistence, quarantine, live publishing, candle persistence) hardcoded the literal
 * {@code ProviderName.KITE} independently. That duplicated the "today's live broker is Kite"
 * assumption in five unrelated places with no single point of change and no documented
 * rationale at the call site. This component centralizes that resolution behind one
 * injectable, documented seam: if the live-broker policy is ever revisited, exactly one
 * class changes, and every generic processing path picks it up automatically -- rather than
 * requiring a grep-and-replace across unrelated packages.
 */
@Component
public class LiveMarketDataProvider {

    /**
     * Resolves the provider that produced the currently-active live market-data feed.
     *
     * <p>This is intentionally a fixed, policy-driven value rather than a per-tick/per-candle
     * parameter: the live ingestion pipeline (ticks, candles, corrections, quarantine) has no
     * per-event provider tag today (see {@code NormalizedTick}/{@code CandleBar}), because only
     * one broker is ever live. Historical ingestion, which does support multiple providers
     * concurrently, resolves its provider independently via
     * {@code ApplicationProperties.Provider#historicalSelection()} (see
     * {@code DatasetManifestService}) and must keep doing so -- it must never call this method.
     */
    public ProviderName current() {
        return ProviderName.KITE;
    }
}
