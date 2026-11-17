package com.marketdata.calendar.controller.dto;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.model.MarketSessionState;

import java.time.ZonedDateTime;

public record CurrentMarketStatusResponse(
        MarketSegment segment,
        MarketSessionState currentState,
        boolean isLiveFeedActive,
        boolean isOrderExecutionAllowed,
        ZonedDateTime timestamp
) {}