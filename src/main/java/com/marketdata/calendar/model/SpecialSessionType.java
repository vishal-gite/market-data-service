package com.marketdata.calendar.model;

/**
 * Discriminates between structurally different kinds of {@link SpecialTradingSession}. The
 * session-window fields alone (pre-open/trading start/trading end) cannot distinguish an
 * extended evening session from a standard day that simply closes early, yet the two require
 * different live {@link MarketSessionState} and watermark-flush semantics -- see KI-17.
 */
public enum SpecialSessionType {
    /** Extra, evening-only session outside the standard daytime schedule (e.g. Diwali Muhurat trading). */
    MUHURAT,
    /** A standard daytime session whose trading-end is earlier than the segment's usual close. */
    EARLY_CLOSURE,
    /** Any other explicitly scheduled non-standard session (e.g. a weekend DR/contingency drill). */
    OTHER
}
