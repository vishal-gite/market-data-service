package com.marketdata.instrument.canonical;

/**
 * Outcome of {@link CanonicalInstrumentMappingService#resolveMappingCoverage} — a
 * point-in-time check that a (provider, providerInstrumentId) pair has <b>continuous,
 * unambiguous</b> valid canonical-mapping coverage across an entire requested
 * {@code [from, to)} interval (R1.03 / Part-1 residual review finding).
 *
 * <p>Checking only the <em>distinct</em> canonical ids overlapping a range (the previous
 * {@link CanonicalInstrumentMappingService#resolveDistinctCanonicalIdsOverlapping} behaviour)
 * is necessary but not sufficient: an A -&gt; unmapped -&gt; A history produces exactly one
 * distinct id ({@code A}), identical to true continuous A coverage, yet the middle period has
 * no valid mapping at all. {@link #NO_CONTINUOUS_MAPPING} exists specifically to distinguish
 * that case from {@link #FULLY_RESOLVED}.
 */
public enum MappingCoverageStatus {

    /** Exactly one canonical id was validly, continuously mapped across the whole interval. */
    FULLY_RESOLVED,

    /** No valid mapping overlaps the requested interval at all. */
    NO_MAPPING,

    /**
     * At least one sub-interval of {@code [from, to)} has no valid, resolvable mapping,
     * even though mapped periods exist before and/or after the gap (e.g. A -&gt; unmapped -&gt; A,
     * an unmapped interval before the first mapping, or after the last one).
     */
    NO_CONTINUOUS_MAPPING,

    /**
     * Coverage is continuous (no gap), but more than one distinct canonical id was genuinely
     * in effect for part of the interval — either sequentially (A -&gt; B -&gt; A) or because two
     * mappings with different canonical ids overlap in time (a data error, not merely a
     * transition).
     */
    AMBIGUOUS_MULTIPLE_IDENTITIES
}
