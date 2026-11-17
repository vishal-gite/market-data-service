package com.marketdata.instrument.model;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.Objects;
import java.util.UUID;

public record DerivativeContract(
        long instrumentToken,
        UUID versionId,
        String underlying,
        LocalDate expiryDate,
        BigDecimal strikePrice,
        OptionType optionType,
        int lotSize,
        BigDecimal tickSize,
        String contractType,
        String tradingSymbol,
        String exchange
) {
    public DerivativeContract {
        Objects.requireNonNull(underlying, "underlying cannot be null");
        Objects.requireNonNull(expiryDate, "expiryDate cannot be null");
        Objects.requireNonNull(tradingSymbol, "tradingSymbol cannot be null");
        Objects.requireNonNull(exchange, "exchange cannot be null");
        if (instrumentToken <= 0) {
            throw new IllegalArgumentException("instrumentToken must be strictly positive");
        }
    }

    public boolean isOption() {
        return optionType != null && strikePrice != null;
    }

    public boolean isFuture() {
        return !isOption();
    }
}