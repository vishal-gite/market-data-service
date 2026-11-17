package com.marketdata.calendar.controller.dto;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.model.MarketSessionState;

import java.time.LocalDate;
import java.time.LocalTime;

public record TradingScheduleResponse(
        LocalDate date,
        MarketSegment segment,
        MarketSessionState state,
        boolean isTradingDay,
        LocalTime tradingStart,
        LocalTime tradingEnd
) {}