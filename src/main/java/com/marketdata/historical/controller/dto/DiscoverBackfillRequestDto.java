package com.marketdata.historical.controller.dto;

import com.marketdata.candle.model.TimeFrame;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

public record DiscoverBackfillRequestDto(
        @NotEmpty List<String> underlyings,
        boolean includeUnderlying,
        boolean includeOptions,
        boolean includeFutures,
        List<LocalDate> expiries,
        List<BigDecimal> strikes,
        @NotNull Instant fromTimestamp,
        @NotNull Instant toTimestamp,
        TimeFrame timeFrame
) {}
