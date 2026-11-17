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
     * Finds the last Thursday (or preceding business day if holiday) of a given month.
     */
    public LocalDate resolveMonthlyExpiry(int year, int month, MarketSegment segment) {
        LocalDate lastDayOfMonth = LocalDate.of(year, month, 1).with(TemporalAdjusters.lastDayOfMonth());
        LocalDate lastThursday = lastDayOfMonth.with(TemporalAdjusters.previousOrSame(DayOfWeek.THURSDAY));
        return resolveActualExpiryDate(lastThursday, segment);
    }
}