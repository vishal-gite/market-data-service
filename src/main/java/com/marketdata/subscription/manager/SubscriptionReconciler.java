package com.marketdata.subscription.manager;

import com.marketdata.subscription.model.SubscriptionMode;
import com.marketdata.subscription.model.SubscriptionPlan;
import com.marketdata.subscription.model.SubscriptionRecord;
import com.marketdata.subscription.model.SubscriptionStatus;
import com.marketdata.subscription.model.SubscriptionTarget;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.*;
import java.util.function.Function;
import java.util.stream.Collectors;

@Component
public class SubscriptionReconciler {

    private static final Logger log = LoggerFactory.getLogger(SubscriptionReconciler.class);
    private final SubscriptionModeResolver modeResolver;

    public SubscriptionReconciler(SubscriptionModeResolver modeResolver) {
        this.modeResolver = modeResolver;
    }

    public SubscriptionPlan computeReconciliationPlan(
            Set<SubscriptionTarget> desiredTargets,
            List<SubscriptionRecord> activeRecords
    ) {
        Map<Long, SubscriptionRecord> activeMap = activeRecords.stream()
                .collect(Collectors.toMap(SubscriptionRecord::instrumentToken, Function.identity(), (a, b) -> a));

        Map<Long, SubscriptionTarget> desiredMap = desiredTargets.stream()
                .collect(Collectors.toMap(SubscriptionTarget::instrumentToken, Function.identity(), (a, b) -> a));

        Set<SubscriptionTarget> toSubscribe = new HashSet<>();
        Set<Long> toUnsubscribe = new HashSet<>();
        Map<SubscriptionMode, Set<Long>> toChangeMode = new EnumMap<>(SubscriptionMode.class);

        // 1. Identify New Subscriptions or Mode Upgrades
        for (SubscriptionTarget desired : desiredTargets) {
            SubscriptionRecord active = activeMap.get(desired.instrumentToken());
            if (active == null) {
                toSubscribe.add(desired);
            } else if (identityChanged(active, desired)) {
                toUnsubscribe.add(active.instrumentToken());
                toSubscribe.add(desired);
            } else if (active.status() == SubscriptionStatus.PENDING_ADD
                    || active.status() == SubscriptionStatus.FAILED
                    || active.status() == SubscriptionStatus.SUSPENDED
                    || active.status() == SubscriptionStatus.PENDING_REMOVE
                    || active.currentMode() == null) {
                toSubscribe.add(desired);
            } else {
                SubscriptionMode resolvedMode = modeResolver.resolveOptimalMode(
                        desired.instrumentToken(), active.currentMode(), desired.requestedMode());
                if (resolvedMode != active.currentMode()) {
                    toChangeMode.computeIfAbsent(resolvedMode, k -> new HashSet<>()).add(active.instrumentToken());
                }
            }
        }

        // 2. Identify Stale Tokens to Unsubscribe
        for (SubscriptionRecord active : activeRecords) {
            if (!desiredMap.containsKey(active.instrumentToken())) {
                // If the active token is not in desired set, mark for unsubscribe
                toUnsubscribe.add(active.instrumentToken());
            }
        }

        SubscriptionPlan plan = new SubscriptionPlan(toSubscribe, toUnsubscribe, toChangeMode);
        log.info("Reconciliation Plan calculated: [Add: {}, Remove: {}, ModeChanges: {}]",
                plan.tokensToSubscribe().size(), plan.tokensToUnsubscribe().size(), plan.tokensToChangeMode().size());

        return plan;
    }

    private boolean identityChanged(SubscriptionRecord active, SubscriptionTarget desired) {
        if (active.contractIdentity() == null) {
            return desired.instrumentMasterVersion() != null;
        }
        return !active.contractIdentity().equals(desired.contractIdentity());
    }
}