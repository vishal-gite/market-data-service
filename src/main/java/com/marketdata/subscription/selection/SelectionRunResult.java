package com.marketdata.subscription.selection;

import com.marketdata.subscription.model.SubscriptionTarget;

import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;

public record SelectionRunResult(
        UUID runId,
        Instant selectedAt,
        String selectionMode,
        MarketContext context,
        Set<SubscriptionTarget> targets,
        List<SelectionDecision> decisions,
        int candidateCount,
        int selectedCount,
        int rejectedCount
) {}
