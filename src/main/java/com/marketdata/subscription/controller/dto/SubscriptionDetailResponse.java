package com.marketdata.subscription.controller.dto;

import com.marketdata.subscription.model.SubscriptionMode;
import com.marketdata.subscription.model.SubscriptionStatus;

import java.time.Instant;
import java.util.UUID;

public record SubscriptionDetailResponse(
        UUID id,
        long instrumentToken,
        String tradingSymbol,
        String exchange,
        SubscriptionMode currentMode,
        SubscriptionStatus status,
        String connectionId,
        Instant subscribedAt,
        Instant lastUpdatedAt
) {}