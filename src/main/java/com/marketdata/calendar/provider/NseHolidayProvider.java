package com.marketdata.calendar.provider;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.model.SpecialTradingSession;
import com.marketdata.calendar.model.TradingHoliday;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.LocalDate;
import java.time.LocalTime;
import java.util.*;

@Component
public class NseHolidayProvider implements ExchangeHolidayProvider {

    private static final Logger log = LoggerFactory.getLogger(NseHolidayProvider.class);

    @Override
    public List<TradingHoliday> fetchOfficialHolidays(int year) {
        log.info("Loading baseline NSE Exchange holidays for year: {}", year);
        List<TradingHoliday> holidays = new ArrayList<>();
        Set<MarketSegment> allSegments = EnumSet.allOf(MarketSegment.class);

        // Core Indian Market Fixed Holidays
        holidays.add(new TradingHoliday(LocalDate.of(year, 1, 26), "Republic Day", allSegments, false));
        holidays.add(new TradingHoliday(LocalDate.of(year, 8, 15), "Independence Day", allSegments, false));
        holidays.add(new TradingHoliday(LocalDate.of(year, 10, 2), "Mahatma Gandhi Jayanti", allSegments, false));
        holidays.add(new TradingHoliday(LocalDate.of(year, 12, 25), "Christmas", allSegments, false));

        return holidays;
    }

    @Override
    public List<SpecialTradingSession> fetchSpecialSessions(int year) {
        List<SpecialTradingSession> specials = new ArrayList<>();
        // Example: Diwali Laxmi Pujan (Muhurat Trading) slot
        specials.add(new SpecialTradingSession(
                LocalDate.of(year, 11, 1),
                LocalTime.of(18, 0),
                LocalTime.of(18, 15),
                LocalTime.of(19, 15),
                "Diwali Muhurat Trading Session",
                EnumSet.of(MarketSegment.NSE_EQUITY, MarketSegment.NSE_FNO)
        ));
        return specials;
    }
}