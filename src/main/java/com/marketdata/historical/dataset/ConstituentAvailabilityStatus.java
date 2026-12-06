package com.marketdata.historical.dataset;

/**
 * Per-constituent (instrument/timeframe/trading-date) availability within a dataset revision.
 * Generalizes the Phase 4.3 {@code MissingDataEvaluationStatus} "never fabricate, always
 * distinguish evaluated-vs-unknown" discipline to the dataset level. See
 * {@code docs/service-1-phase5/TIMEFRAME_AND_CORRECTION_SEMANTICS.md} Part 3.
 */
public enum ConstituentAvailabilityStatus {
    /** Source data exists and covers the bucket within tolerance. */
    AVAILABLE,

    /** A gap exists but the backfill engine has not yet completed an attempt to fill it. */
    MISSING_RECOVERABLE,

    /**
     * The backfill engine attempted this range and the provider could not supply it (e.g. an
     * expired options contract beyond provider retention). Never inferred — only propagated
     * from already-recorded provider-limitation evidence; this phase never calls a provider
     * client directly.
     */
    UNAVAILABLE_PROVIDER_LIMITATION,

    /** Coverage for this bucket has not yet been evaluated at all. */
    UNKNOWN
}
