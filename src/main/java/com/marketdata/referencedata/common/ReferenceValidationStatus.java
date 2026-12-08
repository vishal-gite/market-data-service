package com.marketdata.referencedata.common;

/**
 * Validation status shared by Batch 5 reference-data subsystems (risk-free rate,
 * corporate actions, index constituents). Deliberately separate from
 * {@code com.marketdata.instrument.canonical.ValidationStatus} since that enum is specific
 * to canonical-instrument mapping structural validity, not source reference-data trust.
 */
public enum ReferenceValidationStatus {
    /** Structurally valid and consistent with existing records for the same identity. */
    VALID,
    /** Structurally invalid or conflicting with an existing record; never used for lookups. */
    INVALID,
    /** Accepted for storage but not yet cross-checked against a second authoritative source. */
    UNVERIFIED
}
