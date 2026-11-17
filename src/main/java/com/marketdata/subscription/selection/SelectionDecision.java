package com.marketdata.subscription.selection;

import com.marketdata.subscription.model.SubscriptionMode;
import com.marketdata.subscription.model.SubscriptionPriority;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Map;
import java.util.UUID;

public record SelectionDecision(
        UUID runId,
        Instant selectedAt,
        String selectionMode,
        String contractIdentity,
        Long instrumentToken,
        String tradingSymbol,
        String exchange,
        UUID instrumentMasterVersion,
        String underlying,
        LocalDate expiry,
        BigDecimal strike,
        String optionType,
        String instrumentType,
        String segment,
        boolean eligible,
        boolean selected,
        String reason,
        String rejectionReason,
        MarketRegime marketRegime,
        String coverageGroup,
        Double rankingScore,
        SubscriptionTier tier,
        SubscriptionMode mode,
        SubscriptionPriority priority,
        String owningConnection,
        Map<String, Object> observations
) {
    public SelectionDecision withSelection(boolean selected, String reason, String rejectionReason) {
        return new SelectionDecision(runId, selectedAt, selectionMode, contractIdentity, instrumentToken,
                tradingSymbol, exchange, instrumentMasterVersion, underlying, expiry, strike, optionType,
                instrumentType, segment, eligible, selected, reason == null ? this.reason : reason,
                rejectionReason == null ? this.rejectionReason : rejectionReason, marketRegime,
                coverageGroup, rankingScore, tier, mode, priority, owningConnection, observations);
    }

    public SelectionDecision withTarget(
            boolean selected,
            String reason,
            String rejectionReason,
            com.marketdata.subscription.model.SubscriptionTarget target
    ) {
        return new SelectionDecision(runId, selectedAt, selectionMode, contractIdentity, instrumentToken,
                tradingSymbol, exchange, instrumentMasterVersion, underlying, expiry, strike, optionType,
                instrumentType, segment, eligible, selected, reason, rejectionReason, marketRegime,
                coverageGroup, rankingScore, target == null ? tier : target.tier(),
                target == null ? mode : target.requestedMode(),
                target == null ? priority : target.priority(), owningConnection, observations);
    }
}
