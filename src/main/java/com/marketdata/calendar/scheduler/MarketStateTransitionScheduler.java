package com.marketdata.calendar.scheduler;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.service.TradingCalendarService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class MarketStateTransitionScheduler {

    private static final Logger log = LoggerFactory.getLogger(MarketStateTransitionScheduler.class);

    private final TradingCalendarService calendarService;

    public MarketStateTransitionScheduler(TradingCalendarService calendarService) {
        this.calendarService = calendarService;
    }

    /**
     * Runs every 30 seconds to detect precise state transitions
     */
    @Scheduled(fixedRate = 30000)
    public void monitorStateTransitions() {
        for (MarketSegment segment : MarketSegment.values()) {
            calendarService.getCurrentSessionState(segment);
        }
    }
}