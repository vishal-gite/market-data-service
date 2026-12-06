package com.marketdata.instrument.canonical;

import com.marketdata.calendar.model.MarketSegment;

import java.util.Locale;
import java.util.Optional;

/**
 * Resolves a {@link CanonicalInstrument}'s actual market segment ({@link MarketSegment}, used
 * for trading-calendar lookups) from its {@code exchange} field (rem-4.2/Task 1.7 remediation).
 *
 * <p>Prior to this resolver, correction reprocessing
 * ({@code StalePartitionReprocessingScheduler}) resolved every instrument -- equity or F&amp;O --
 * against one statically configured default segment (historically {@code NSE_EQUITY}; see
 * {@code KI-14}). That silently applied the equity trading calendar/session rules to F&amp;O
 * corrections, which is wrong whenever F&amp;O has a different special session or holiday from
 * the equity segment on the same exchange.</p>
 *
 * <p>{@link CanonicalInstrumentAttributes#exchange()}/{@link CanonicalInstrument#exchange()} is
 * the raw Kite exchange code, not a free-form label: equities/indices carry the cash-market
 * exchange code ({@code NSE}, {@code BSE}, ...) while futures/options carry the derivatives
 * exchange code ({@code NFO}, {@code BFO}, {@code MCX}, ...) -- see
 * {@code KiteInstrumentMappingSyncService#toAttributes(Instrument)} /
 * {@code #toAttributes(DerivativeContract)}. This mapping is therefore derived directly from
 * that exchange code, not guessed from {@code instrumentClass} alone (an {@code INDEX} can
 * legitimately sit on either the equity or the F&amp;O exchange code depending on provider).</p>
 */
public final class CanonicalInstrumentSegmentResolver {

    private CanonicalInstrumentSegmentResolver() {
    }

    /**
     * @return the resolved {@link MarketSegment}, or empty if the instrument's exchange code is
     *         not one this platform currently recognizes -- callers must never guess a segment
     *         in that case, only fall back to an explicit, logged default.
     */
    public static Optional<MarketSegment> resolve(CanonicalInstrument instrument) {
        if (instrument == null || instrument.exchange() == null) {
            return Optional.empty();
        }
        String exchange = instrument.exchange().trim().toUpperCase(Locale.ROOT);
        return switch (exchange) {
            case "NSE" -> Optional.of(MarketSegment.NSE_EQUITY);
            case "NFO" -> Optional.of(MarketSegment.NSE_FNO);
            case "BSE" -> Optional.of(MarketSegment.BSE_EQUITY);
            case "BFO" -> Optional.of(MarketSegment.BSE_FNO);
            case "MCX" -> Optional.of(MarketSegment.MCX_COMMODITY);
            default -> Optional.empty();
        };
    }
}
