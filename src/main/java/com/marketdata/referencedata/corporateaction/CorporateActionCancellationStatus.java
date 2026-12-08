package com.marketdata.referencedata.corporateaction;

/**
 * Lifecycle status of one revision of a corporate action record (Task 2.11): a revised or
 * cancelled record is never deleted -- a new row with {@code revision + 1} is appended and
 * the earlier row's {@code cancellationStatus} is updated, preserving a complete audit
 * trail of what was known/announced at each point in time.
 */
public enum CorporateActionCancellationStatus {
    ACTIVE,
    REVISED,
    CANCELLED
}
