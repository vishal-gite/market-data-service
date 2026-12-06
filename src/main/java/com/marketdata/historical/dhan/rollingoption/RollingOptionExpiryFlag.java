package com.marketdata.historical.dhan.rollingoption;

/**
 * Verified request enumeration for Dhan's {@code /charts/rollingoption} endpoint's
 * {@code expiryFlag} field ("WEEK" or "MONTH"), confirmed against the official {@code dhanhq}
 * Python SDK's {@code expired_options_data()} (see {@link RollingOptionDataField}'s javadoc for
 * the verification source).
 */
public enum RollingOptionExpiryFlag {
    WEEK,
    MONTH
}
