package com.marketdata.calendar.metrics;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.model.MarketSessionState;

public interface CalendarMetricsRecorder {
    void recordStateTransition(MarketSegment segment, MarketSessionState newState);
}