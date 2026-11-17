package com.marketdata.subscription.controller.dto;

import com.marketdata.subscription.model.SubscriptionMode;
import com.marketdata.subscription.model.SubscriptionPriority;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

public record ManualSubscriptionRequest(
        @Positive long instrumentToken,
        @NotBlank String tradingSymbol,
        @NotBlank String exchange,
        @NotNull SubscriptionMode mode,
        SubscriptionPriority priority
) {}