package com.marketdata.historical.controller.dto;

import com.marketdata.candle.model.TimeFrame;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

import java.time.Instant;

public record TriggerBackfillRequestDto(
        @Positive long instrumentToken,
        @NotBlank String tradingSymbol,
        @NotNull Instant fromTimestamp,
        @NotNull Instant toTimestamp,
        TimeFrame timeFrame,
        boolean isDerivative
) {}