package com.marketdata.calendar.provider;

import com.marketdata.calendar.model.SpecialTradingSession;
import com.marketdata.calendar.model.TradingHoliday;

import java.util.List;

public interface ExchangeHolidayProvider {
    List<TradingHoliday> fetchOfficialHolidays(int year);
    List<SpecialTradingSession> fetchSpecialSessions(int year);
}