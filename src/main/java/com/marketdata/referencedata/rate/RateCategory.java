package com.marketdata.referencedata.rate;

/**
 * Category of risk-free/reference interest rate observation. These are NOT interchangeable:
 * a 91-day Treasury Bill yield, the RBI policy repo rate, an overnight call-money rate and a
 * bank deposit rate are distinct quoting conventions with different compounding/day-count
 * assumptions. Service 1 preserves the source category as-is; converting one into another
 * (e.g. building a discount curve) is a downstream Service 2 responsibility.
 */
public enum RateCategory {
    TBILL_YIELD,
    REPO_RATE,
    OVERNIGHT_RATE,
    DEPOSIT_RATE,
    OTHER
}
