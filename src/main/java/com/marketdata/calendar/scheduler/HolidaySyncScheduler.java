package com.marketdata.calendar.scheduler;

import com.marketdata.calendar.service.TradingCalendarService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDate;

@Component
public class HolidaySyncScheduler {

    private static final Logger log = LoggerFactory.getLogger(HolidaySyncScheduler.class);

    private final TradingCalendarService calendarService;

    public HolidaySyncScheduler(TradingCalendarService calendarService) {
        this.calendarService = calendarService;
    }

    /**
     * Runs daily at 00:01:00 AM IST to refresh year schedules and special sessions
     */
    @Scheduled(cron = "0 1 0 * * *", zone = "Asia/Kolkata")
    public void runMidnightCalendarSync() {
        int currentYear = LocalDate.now().getYear();
        log.info("Executing scheduled midnight calendar alignment for year: {}", currentYear);
        calendarService.syncAnnualHolidays(currentYear);
    }
}