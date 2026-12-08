package com.marketdata.referencedata.common;

/** Availability/freshness classification shared by Batch 5 reference-data subsystems. */
public enum ReferenceAvailabilityStatus {
    /** Known, within its configured freshness window. */
    AVAILABLE,
    /** Known, but older than its configured freshness window -- must not be silently trusted. */
    STALE,
    /** No trustworthy observation exists for the requested identity/time; never fabricated. */
    UNAVAILABLE
}
