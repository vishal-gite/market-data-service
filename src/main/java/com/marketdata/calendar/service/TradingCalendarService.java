package com.marketdata.calendar.service;

import com.marketdata.calendar.model.*;

import java.time.LocalDate;
import java.util.List;

public interface TradingCalendarService {
    MarketSessionState getCurrentSessionState(MarketSegment segment);
    boolean isCurrentTimeTradingWindow(MarketSegment segment);
    TradingSessionWindow getSessionWindow(LocalDate date, MarketSegment segment);
    LocalDate getPreviousTradingDay(LocalDate date, MarketSegment segment);
    LocalDate getNextTradingDay(LocalDate date, MarketSegment segment);
    LocalDate resolveExpiryDate(LocalDate theoreticalDate, MarketSegment segment);
    void syncAnnualHolidays(int year);
    List<TradingHoliday> getHolidays(int year);
}