package com.marketdata.historical.dhan.rollingoption;

/**
 * Which rolling expiry bucket an {@link RollingOptionObservation} belongs to. A rolling series
 * is defined relative to time-to-expiry, not a fixed calendar expiry date -- "the current weekly
 * expiry" on 2026-01-05 is a different actual contract than "the current weekly expiry" on
 * 2026-01-12. {@link RollingOptionObservation#actualExpiry()} carries the real expiry date the
 * provider resolved this classification to on that observation's date, never the other way
 * around (never inferring a classification from today's calendar).
 */
public enum RollingOptionExpirySeries {
    CURRENT_WEEK,
    NEXT_WEEK,
    CURRENT_MONTH,
    NEXT_MONTH
}
