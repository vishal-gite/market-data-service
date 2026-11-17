package com.marketdata.subscription.manager;

import com.marketdata.subscription.model.SubscriptionMode;
import com.marketdata.subscription.model.SubscriptionPriority;
import com.marketdata.subscription.model.SubscriptionRecord;
import com.marketdata.subscription.model.SubscriptionStatus;
import com.marketdata.subscription.model.SubscriptionTarget;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertTrue;

class SubscriptionReconcilerTest {

    private final SubscriptionReconciler reconciler =
            new SubscriptionReconciler(new SubscriptionModeResolver());

    @Test
    void keepsDispatchedDesiredSubscriptionsOutOfAddPlan() {
        SubscriptionTarget target = target();

        var plan = reconciler.computeReconciliationPlan(
                Set.of(target),
                List.of(record(SubscriptionStatus.DISPATCHED))
        );

        assertTrue(plan.tokensToSubscribe().isEmpty());
    }

    @Test
    void retriesPendingDesiredSubscriptions() {
        SubscriptionTarget target = target();

        var plan = reconciler.computeReconciliationPlan(
                Set.of(target),
                List.of(record(SubscriptionStatus.PENDING_ADD))
        );

        assertTrue(plan.tokensToSubscribe().contains(target));
    }

    @Test
    void retriesActiveRecordWithUnknownCurrentModeAsSubscription() {
        SubscriptionTarget target = target();
        SubscriptionRecord recordWithoutMode = SubscriptionRecord.createInitial(target, "WS_CONN_0")
                .withStatus(SubscriptionStatus.ACTIVE, null);

        var plan = reconciler.computeReconciliationPlan(Set.of(target), List.of(recordWithoutMode));

        assertTrue(plan.tokensToSubscribe().contains(target));
        assertTrue(plan.tokensToChangeMode().isEmpty());
    }

    private static SubscriptionTarget target() {
        return new SubscriptionTarget(
                123L,
                "TEST",
                "NSE",
                SubscriptionMode.LTP,
                SubscriptionPriority.CRITICAL_SPOT,
                "test"
        );
    }

    private static SubscriptionRecord record(SubscriptionStatus status) {
        return new SubscriptionRecord(
                UUID.randomUUID(),
                123L,
                "TEST",
                "NSE",
                SubscriptionMode.LTP,
                status,
                SubscriptionPriority.CRITICAL_SPOT,
                "WS_CONN_0",
                "test",
                Instant.EPOCH,
                Instant.EPOCH,
                null
        );
    }
}
