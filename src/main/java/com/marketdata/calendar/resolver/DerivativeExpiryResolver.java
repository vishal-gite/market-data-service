package com.marketdata.calendar.resolver;

import com.marketdata.calendar.model.MarketSegment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.DayOfWeek;
import java.time.LocalDate;
import java.time.temporal.TemporalAdjusters;

@Component
public class DerivativeExpiryResolver {

    private static final Logger log = LoggerFactory.getLogger(DerivativeExpiryResolver.class);
    private final TradingDayCalculator tradingDayCalculator;

    /**
     * R14 fix: NSE moved all index and stock derivative expiries from Thursday to Tuesday per
     * NSE Circular NSE/FAOP/68747 dated June 25, 2025. BSE (SENSEX/BANKEX) expiries remain on
     * Thursday and are unaffected. This effective date must only be used for the NSE_FNO segment;
     * see {@link #resolveExpiryDayOfWeek(MarketSegment, LocalDate)}.
     */
    static final LocalDate NSE_TUESDAY_EXPIRY_EFFECTIVE_DATE = LocalDate.of(2025, 6, 25);

    public DerivativeExpiryResolver(TradingDayCalculator tradingDayCalculator) {
        this.tradingDayCalculator = tradingDayCalculator;
    }

    /**
     * Resolves the authoritative settlement expiry date.
     * Rule: If targeted theoretical expiry is a holiday/weekend, roll backwards to nearest previous trading day.
     */
    public LocalDate resolveActualExpiryDate(LocalDate theoreticalExpiry, MarketSegment segment) {
        if (tradingDayCalculator.isTradingDay(theoreticalExpiry, segment)) {
            return theoreticalExpiry;
        }

        LocalDate adjustedExpiry = tradingDayCalculator.getPreviousTradingDay(theoreticalExpiry, segment);
        log.warn("EXPIRY ROLLBACK: Theoretical expiry {} is a non-trading day! Adjusted to previous trading day: {}",
                theoreticalExpiry, adjustedExpiry);
        return adjustedExpiry;
    }

    /**
     * Determines the effective-dated weekly expiry day-of-week for a given segment, as of a
     * specific reference date (the un-adjusted theoretical expiry date under consideration).
     * NSE_FNO contracts expiring on/after {@link #NSE_TUESDAY_EXPIRY_EFFECTIVE_DATE} settle on
     * Tuesday; contracts referencing an earlier date retain the legacy Thursday convention.
     * All other segments (e.g. BSE_FNO/SENSEX) are unaffected and remain Thursday.
     */
    public DayOfWeek resolveExpiryDayOfWeek(MarketSegment segment, LocalDate referenceDate) {
        if (segment == MarketSegment.NSE_FNO) {
            return referenceDate.isBefore(NSE_TUESDAY_EXPIRY_EFFECTIVE_DATE) ? DayOfWeek.THURSDAY : DayOfWeek.TUESDAY;
        }
        return DayOfWeek.THURSDAY;
    }

    /**
     * Finds the last occurrence of the segment's effective-dated expiry weekday (or preceding
     * business day if that date is a holiday) of a given month.
     */
    public LocalDate resolveMonthlyExpiry(int year, int month, MarketSegment segment) {
        LocalDate lastDayOfMonth = LocalDate.of(year, month, 1).with(TemporalAdjusters.lastDayOfMonth());
        DayOfWeek expiryDayOfWeek = resolveExpiryDayOfWeek(segment, lastDayOfMonth);
        LocalDate lastExpiryWeekday = lastDayOfMonth.with(TemporalAdjusters.previousOrSame(expiryDayOfWeek));
        return resolveActualExpiryDate(lastExpiryWeekday, segment);
    }

    /**
     * Resolves the weekly expiry date for the ISO week containing {@code anyDateInWeek}, applying
     * the segment's effective-dated expiry weekday and rolling back to the previous trading day
     * if that weekday is a holiday.
     */
    public LocalDate resolveWeeklyExpiry(LocalDate anyDateInWeek, MarketSegment segment) {
        DayOfWeek expiryDayOfWeek = resolveExpiryDayOfWeek(segment, anyDateInWeek);
        LocalDate weekStart = anyDateInWeek.with(DayOfWeek.MONDAY);
        LocalDate theoreticalExpiry = weekStart.plusDays(expiryDayOfWeek.getValue() - 1L);
        return resolveActualExpiryDate(theoreticalExpiry, segment);
    }
}