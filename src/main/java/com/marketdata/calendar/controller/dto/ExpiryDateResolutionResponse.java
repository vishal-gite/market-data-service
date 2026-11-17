package com.marketdata.calendar.controller.dto;

import com.marketdata.calendar.model.MarketSegment;

import java.time.LocalDate;

public record ExpiryDateResolutionResponse(
        MarketSegment segment,
        LocalDate theoreticalExpiry,
        LocalDate actualSettlementExpiry,
        boolean wasAdjustedForHoliday
) {}