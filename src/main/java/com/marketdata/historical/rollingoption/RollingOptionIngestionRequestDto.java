package com.marketdata.historical.rollingoption;

import com.marketdata.historical.dhan.rollingoption.RollingOptionDataField;
import com.marketdata.historical.dhan.rollingoption.RollingOptionExpiryFlag;
import com.marketdata.instrument.model.OptionType;

import java.time.LocalDate;
import java.util.List;

/** REST submission DTO for {@code POST /api/v1/historical/rolling-options}. */
public record RollingOptionIngestionRequestDto(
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
    public RollingOptionIngestionRequest toDomain() {
        return new RollingOptionIngestionRequest(
                underlyingSecurityId, exchangeSegment, instrumentType, expiryFlag, expiryCode,
                strikeSelections, optionType, requiredFields, fromDate, toDate, intervalMinutes);
    }
}
