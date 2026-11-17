package com.marketdata.subscription.selection;

import com.marketdata.subscription.model.SubscriptionTarget;

import java.util.Map;
import java.util.Set;

public record AntiChurnResult(
        Set<SubscriptionTarget> targets,
        Map<String, String> adjustedReasons
) {}
