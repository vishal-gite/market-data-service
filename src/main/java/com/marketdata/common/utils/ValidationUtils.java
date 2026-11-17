package com.marketdata.common.utils;

import java.math.BigDecimal;

public final class ValidationUtils {

    private ValidationUtils() {}

    public static void requireStrictlyPositive(long value, String fieldName) {
        if (value <= 0) {
            throw new IllegalArgumentException(fieldName + " must be strictly positive (> 0), got: " + value);
        }
    }

    public static void requirePositivePrice(BigDecimal price, String fieldName) {
        if (price == null || price.compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException(fieldName + " must be strictly positive (> 0.0), got: " + price);
        }
    }

    public static void requireNonNegative(long value, String fieldName) {
        if (value < 0) {
            throw new IllegalArgumentException(fieldName + " cannot be negative, got: " + value);
        }
    }
}