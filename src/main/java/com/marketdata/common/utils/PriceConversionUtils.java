package com.marketdata.common.utils;

import java.math.BigDecimal;
import java.math.RoundingMode;

public final class PriceConversionUtils {

    private static final BigDecimal HUNDRED = new BigDecimal("100");

    private PriceConversionUtils() {}

    /**
     * Converts raw integer paise to standard 2-decimal scale BigDecimal Rupee.
     * Example: 2450050 paise -> 24500.50
     */
    public static BigDecimal paiseToRupee(long paise) {
        return BigDecimal.valueOf(paise).divide(HUNDRED, 2, RoundingMode.UNNECESSARY);
    }

    /**
     * Converts Rupee BigDecimal to raw long paise.
     * Example: 24500.50 -> 2450050L
     */
    public static long rupeeToPaise(BigDecimal rupee) {
        if (rupee == null) return 0L;
        return rupee.multiply(HUNDRED).setScale(0, RoundingMode.HALF_UP).longValue();
    }

    /**
     * Rounding helper for Option Strike Intervals (e.g. 50 interval for Nifty, 100 for BankNifty).
     */
    public static BigDecimal roundToNearestStrike(BigDecimal spotPrice, BigDecimal strikeInterval) {
        if (spotPrice == null || strikeInterval == null || strikeInterval.compareTo(BigDecimal.ZERO) <= 0) {
            return spotPrice;
        }
        return spotPrice.divide(strikeInterval, 0, RoundingMode.HALF_UP).multiply(strikeInterval);
    }
}