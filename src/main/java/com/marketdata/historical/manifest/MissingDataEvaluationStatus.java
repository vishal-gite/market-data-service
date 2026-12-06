package com.marketdata.historical.manifest;

/**
 * Phase 4.3 reliability fix: distinguishes "coverage was checked and found clean" from
 * "coverage could not be checked" for {@link DatasetManifest#missingDataSummary()}.
 *
 * <p>Before this fix, an unavailable or failed coverage-ledger lookup silently produced the
 * same empty {@code missingDataSummary} list as a successful lookup that found zero gaps —
 * meaning consumers could not tell "no missing data" from "we don't actually know". This
 * field makes that distinction explicit and mandatory to check before trusting an empty
 * {@code missingDataSummary}.
 */
public enum MissingDataEvaluationStatus {
    /**
     * The coverage ledger was successfully queried for this job's instrument/timeframe/date
     * range. {@code missingDataSummary} reflects the real result: empty means genuinely no
     * gaps were found; non-empty lists the actual reconciled gaps.
     */
    EVALUATED,

    /**
     * Coverage could not be evaluated (no coverage service wired, or the lookup failed).
     * {@code missingDataSummary} is empty in this case too, but that emptiness carries no
     * meaning: it must never be read as "no missing data". Consumers that care about data
     * completeness must treat this status as "unknown", not "clean".
     */
    UNAVAILABLE
}
