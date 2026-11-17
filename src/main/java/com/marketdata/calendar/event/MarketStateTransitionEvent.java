package com.marketdata.calendar.event;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.model.MarketSessionState;

import java.time.Instant;
import java.time.LocalDate;

public record MarketStateTransitionEvent(
        MarketSegment segment,
        MarketSessionState previousState,
        MarketSessionState newState,
        LocalDate tradingDate,
        Instant transitionTimestamp,
        String triggeredBy
) {}