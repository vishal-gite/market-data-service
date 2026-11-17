package com.marketdata.subscription.model;

import com.marketdata.subscription.selection.SubscriptionTier;

import java.time.LocalDate;
import java.time.Instant;
import java.math.BigDecimal;
import java.util.UUID;

public record SubscriptionRecord(
        UUID id,
        long instrumentToken,
        String tradingSymbol,
        String exchange,
        SubscriptionMode currentMode,
        SubscriptionStatus status,
        SubscriptionPriority priority,
        String allocatedConnectionId,
        String sourceTag,
        Instant subscribedAt,
        Instant lastUpdatedAt,
        String failureReason,
        String contractIdentity,
        UUID instrumentMasterVersion,
        String underlying,
        LocalDate expiry,
        BigDecimal strike,
        String instrumentType,
        String segment,
        int lotSize,
        BigDecimal tickSize,
        SubscriptionTier tier,
        Instant lastDataObservedAt,
        Instant lastExchangeTimestamp,
        SubscriptionMode desiredMode
) {
    public SubscriptionRecord(
            UUID id,
            long instrumentToken,
            String tradingSymbol,
            String exchange,
            SubscriptionMode currentMode,
            SubscriptionStatus status,
            SubscriptionPriority priority,
            String allocatedConnectionId,
            String sourceTag,
            Instant subscribedAt,
            Instant lastUpdatedAt,
            String failureReason
    ) {
        this(id, instrumentToken, tradingSymbol, exchange, currentMode, status, priority, allocatedConnectionId,
                sourceTag, subscribedAt, lastUpdatedAt, failureReason, null, null, null, null, null, null,
                null, 0, null, null, null, null, currentMode);
    }

    public static SubscriptionRecord createInitial(
            SubscriptionTarget target,
            String connectionId
    ) {
        Instant now = Instant.now();
        return new SubscriptionRecord(
                UUID.randomUUID(),
                target.instrumentToken(),
                target.tradingSymbol(),
                target.exchange(),
                null,
                SubscriptionStatus.PENDING_ADD,
                target.priority(),
                connectionId,
                target.sourceTag(),
                now,
                now,
                null,
                target.contractIdentity(),
                target.instrumentMasterVersion(),
                target.underlying(),
                target.expiry(),
                target.strike(),
                target.instrumentType(),
                target.segment(),
                target.lotSize(),
                target.tickSize(),
                target.tier(),
                null,
                null,
                target.requestedMode()
        );
    }

    public SubscriptionRecord withStatus(SubscriptionStatus newStatus, String reason) {
        return new SubscriptionRecord(
                this.id,
                this.instrumentToken,
                this.tradingSymbol,
                this.exchange,
                this.currentMode,
                newStatus,
                this.priority,
                this.allocatedConnectionId,
                this.sourceTag,
                this.subscribedAt,
                Instant.now(),
                reason,
                this.contractIdentity,
                this.instrumentMasterVersion,
                this.underlying,
                this.expiry,
                this.strike,
                this.instrumentType,
                this.segment,
                this.lotSize,
                this.tickSize,
                this.tier,
                this.lastDataObservedAt,
                this.lastExchangeTimestamp,
                this.desiredMode
        );
    }

    public SubscriptionRecord withMode(SubscriptionMode newMode) {
        return new SubscriptionRecord(
                this.id,
                this.instrumentToken,
                this.tradingSymbol,
                this.exchange,
                newMode,
                this.status,
                this.priority,
                this.allocatedConnectionId,
                this.sourceTag,
                this.subscribedAt,
                Instant.now(),
                this.failureReason,
                this.contractIdentity,
                this.instrumentMasterVersion,
                this.underlying,
                this.expiry,
                this.strike,
                this.instrumentType,
                this.segment,
                this.lotSize,
                this.tickSize,
                this.tier,
                this.lastDataObservedAt,
                this.lastExchangeTimestamp,
                newMode
        );
    }

    public SubscriptionRecord withObservation(Instant observedAt, Instant exchangeTimestamp) {
        return new SubscriptionRecord(
                this.id,
                this.instrumentToken,
                this.tradingSymbol,
                this.exchange,
                this.currentMode,
                this.status,
                this.priority,
                this.allocatedConnectionId,
                this.sourceTag,
                this.subscribedAt,
                observedAt,
                this.failureReason,
                this.contractIdentity,
                this.instrumentMasterVersion,
                this.underlying,
                this.expiry,
                this.strike,
                this.instrumentType,
                this.segment,
                this.lotSize,
                this.tickSize,
                this.tier,
                observedAt,
                exchangeTimestamp,
                this.desiredMode
        );
    }
}