package com.marketdata.common.models;

import com.marketdata.common.enums.Exchange;
import com.marketdata.common.enums.OptionRight;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.Objects;

public record ContractKey(
        String underlying,
        Exchange exchange,
        LocalDate expiryDate,
        BigDecimal strikePrice,
        OptionRight optionRight
) {
    public ContractKey {
        Objects.requireNonNull(underlying, "underlying cannot be null");
        Objects.requireNonNull(exchange, "exchange cannot be null");
        Objects.requireNonNull(expiryDate, "expiryDate cannot be null");
    }

    public boolean isOption() {
        return optionRight != null && strikePrice != null;
    }

    public boolean isFuture() {
        return !isOption();
    }
}