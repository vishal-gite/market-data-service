package com.marketdata.common.models;

import java.math.BigDecimal;

public record DepthEntry(
        int quantity,
        BigDecimal price,
        int orderCount
) {
    public static final DepthEntry EMPTY = new DepthEntry(0, BigDecimal.ZERO, 0);
}