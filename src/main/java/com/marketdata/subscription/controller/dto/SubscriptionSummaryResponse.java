package com.marketdata.subscription.controller.dto;

import java.util.Map;

public record SubscriptionSummaryResponse(
        int totalActiveSubscriptions,
        int maxAllowedLimit,
        double capacityUtilizationPercent,
        Map<String, Long> countByMode,
        Map<String, Long> countByExchange
) {}