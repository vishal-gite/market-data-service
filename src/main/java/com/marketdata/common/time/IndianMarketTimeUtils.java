package com.marketdata.common.time;

import com.marketdata.common.constants.MarketTimeConstants;

import java.time.DayOfWeek;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZonedDateTime;

public final class IndianMarketTimeUtils {

    private IndianMarketTimeUtils() {}

    public static ZonedDateTime toIst(Instant utcInstant) {
        return utcInstant.atZone(MarketTimeConstants.IST_ZONE_ID);
    }

    public static boolean isWeekend(LocalDate date) {
        DayOfWeek dow = date.getDayOfWeek();
        return dow == DayOfWeek.SATURDAY || dow == DayOfWeek.SUNDAY;
    }

    public static boolean isWithinRegularTradingHours(Instant instant) {
        ZonedDateTime ist = toIst(instant);
        if (isWeekend(ist.toLocalDate())) {
            return false;
        }
        LocalTime time = ist.toLocalTime();
        return !time.isBefore(MarketTimeConstants.REGULAR_SESSION_START) &&
                !time.isAfter(MarketTimeConstants.REGULAR_SESSION_END);
    }

    public static boolean isPreOpenSession(Instant instant) {
        ZonedDateTime ist = toIst(instant);
        if (isWeekend(ist.toLocalDate())) {
            return false;
        }
        LocalTime time = ist.toLocalTime();
        return !time.isBefore(MarketTimeConstants.PRE_OPEN_START) &&
                time.isBefore(MarketTimeConstants.REGULAR_SESSION_START);
    }
}