package com.marketdata.historical.rollingoption;

import com.marketdata.historical.dhan.rollingoption.RollingOptionDataField;
import com.marketdata.historical.dhan.rollingoption.RollingOptionExpiryFlag;
import com.marketdata.instrument.model.OptionType;

import java.time.LocalDate;
import java.util.List;
import java.util.regex.Pattern;

/**
 * A validated request to ingest one or more Dhan ATM-relative rolling-option series into
 * durable storage (Batch 4 / Task 2.2). Unlike {@link
 * com.marketdata.historical.dhan.rollingoption.RollingOptionSeriesRequest}, which describes a
 * single provider HTTP call, this describes an ingestion job that may fan out across multiple
 * {@code strikeSelections} (e.g. {@code ["ATM", "ATM+1", "ATM-1"]}) -- Dhan's rolling-option
 * endpoint accepts only one strike selection per request, so a job requesting several is
 * executed as several independently tracked, independently resumable series.
 */
public record RollingOptionIngestionRequest(
        String underlyingSecurityId,
        String exchangeSegment,
        String instrumentType,
        RollingOptionExpiryFlag expiryFlag,
        int expiryCode,
        List<String> strikeSelections,
        OptionType optionType,
        List<RollingOptionDataField> requiredFields,
        LocalDate fromDate,
        LocalDate toDate,
        int intervalMinutes
) {
    private static final Pattern STRIKE_PATTERN = Pattern.compile("ATM([+-]\\d+)?", Pattern.CASE_INSENSITIVE);
    private static final java.util.Set<Integer> VALID_INTERVALS = java.util.Set.of(1, 5, 15, 25, 60);
    private static final int MAX_STRIKE_SELECTIONS_PER_JOB = 10;

    public RollingOptionIngestionRequest {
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
        if (strikeSelections == null || strikeSelections.isEmpty()) {
            throw new IllegalArgumentException("strikeSelections must list at least one ATM-relative selection");
        }
        if (strikeSelections.size() > MAX_STRIKE_SELECTIONS_PER_JOB) {
            throw new IllegalArgumentException(
                    "strikeSelections must not exceed " + MAX_STRIKE_SELECTIONS_PER_JOB
                            + " per job to bound orchestration fan-out (requested "
                            + strikeSelections.size() + ")");
        }
        for (String strike : strikeSelections) {
            if (strike == null || !STRIKE_PATTERN.matcher(strike).matches()) {
                throw new IllegalArgumentException(
                        "every strike selection must be ATM-relative, e.g. \"ATM\", \"ATM+1\", \"ATM-1\" (was: "
                                + strike + ")");
            }
        }
        if (strikeSelections.stream().map(s -> s.toUpperCase(java.util.Locale.ROOT)).distinct().count()
                != strikeSelections.size()) {
            throw new IllegalArgumentException("strikeSelections must not contain duplicates");
        }
        strikeSelections = List.copyOf(strikeSelections);
        if (optionType == null) {
            throw new IllegalArgumentException("optionType is required");
        }
        if (requiredFields == null || requiredFields.isEmpty()) {
            throw new IllegalArgumentException("requiredFields must list at least one field");
        }
        requiredFields = List.copyOf(requiredFields);
        if (!VALID_INTERVALS.contains(intervalMinutes)) {
            throw new IllegalArgumentException("intervalMinutes must be one of [1, 5, 15, 25, 60]");
        }
        if (fromDate == null || toDate == null || toDate.isBefore(fromDate)) {
            throw new IllegalArgumentException("a valid [fromDate, toDate] range is required");
        }
    }
}
