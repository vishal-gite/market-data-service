package com.marketdata.normalization.model;

import java.math.BigDecimal;
import java.util.Objects;

public record PriceScaleSpec(
        int scale,
        int divisorPowerOfTen,
        BigDecimal defaultTickSize
) {
    public PriceScaleSpec {
        Objects.requireNonNull(defaultTickSize, "defaultTickSize cannot be null");
        if (scale < 0 || scale > 8) {
            throw new IllegalArgumentException("Price scale must be between 0 and 8");
        }
    }

    // Standard NSE / NFO / BSE / BFO / MCX (Paise: 10^2 = 100, Tick = 0.05)
    public static final PriceScaleSpec STANDARD_PAISE = new PriceScaleSpec(
            2, 2, new BigDecimal("0.05")
    );

    // Currency Derivatives CDS (10^7 raw wire representation, 4 decimal display scale, Tick = 0.0025)
    public static final PriceScaleSpec CURRENCY_DERIVATIVES = new PriceScaleSpec(
            4, 7, new BigDecimal("0.0025")
    );
}