package com.marketdata.historical.dhan.rollingoption;

import com.marketdata.instrument.model.OptionType;

import java.time.LocalDate;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * One historical request for Dhan's "expired options data" rolling-option series
 * ({@code POST /v2/charts/rollingoption}, exposed by the official Python SDK as
 * {@code expired_options_data()}). Field names, enumerations and constraints below are verified
 * against the official {@code dhanhq} Python SDK source (dhan-oss/DhanHQ-py,
 * {@code src/dhanhq/_historical_data.py}, fetched during the provider-doc verification audit) --
 * not guessed. This superseded an earlier, purely speculative request shape
 * ({@code expirySeries}/{@code atmOffset}) that did not match the real API at all; see git
 * history for the correction.
 *
 * <p>Never an exact-contract/fixed-strike request (mandate section 10's "critical identity
 * constraint"): {@code strike} is always ATM-relative (e.g. {@code "ATM"}, {@code "ATM+1"},
 * {@code "ATM-1"}), never a literal strike price.
 */
public record RollingOptionSeriesRequest(
        String underlyingSecurityId,
        String exchangeSegment,
        String instrumentType,
        RollingOptionExpiryFlag expiryFlag,
        int expiryCode,
        String strike,
        OptionType optionType,
        List<RollingOptionDataField> requiredData,
        LocalDate fromDate,
        LocalDate toDate,
        int intervalMinutes
) {
    private static final Pattern STRIKE_PATTERN = Pattern.compile("ATM([+-]\\d+)?", Pattern.CASE_INSENSITIVE);
    private static final Set<Integer> VALID_INTERVALS = Set.of(1, 5, 15, 25, 60);

    public RollingOptionSeriesRequest {
        if (underlyingSecurityId == null || underlyingSecurityId.isBlank()) {
            throw new IllegalArgumentException("underlyingSecurityId is required");
        }
        if (exchangeSegment == null || exchangeSegment.isBlank()) {
            throw new IllegalArgumentException("exchangeSegment is required");
        }
        if (instrumentType == null || instrumentType.isBlank()) {
            throw new IllegalArgumentException("instrumentType is required");
        }
        if (expiryFlag == null) {
            throw new IllegalArgumentException("expiryFlag is required");
        }
        if (expiryCode < 0 || expiryCode > 3) {
            throw new IllegalArgumentException("expiryCode must be one of [0, 1, 2, 3]");
        }
        if (strike == null || !STRIKE_PATTERN.matcher(strike).matches()) {
            throw new IllegalArgumentException(
                    "strike must be ATM-relative, e.g. \"ATM\", \"ATM+1\", \"ATM-1\" (never a literal price)");
        }
        if (optionType == null) {
            throw new IllegalArgumentException("optionType is required");
        }
        if (requiredData == null || requiredData.isEmpty()) {
            throw new IllegalArgumentException("requiredData must list at least one field");
        }
        requiredData = List.copyOf(requiredData);
        if (!VALID_INTERVALS.contains(intervalMinutes)) {
            throw new IllegalArgumentException("interval must be one of [1, 5, 15, 25, 60]");
        }
        if (fromDate == null || toDate == null || toDate.isBefore(fromDate)) {
            throw new IllegalArgumentException("a valid [fromDate, toDate] range is required");
        }
    }
}
