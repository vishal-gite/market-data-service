package com.marketdata.subscription.manager;

import com.marketdata.subscription.model.SubscriptionMode;
import org.springframework.stereotype.Component;

import java.util.EnumSet;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

@Component
public class SubscriptionModeRequirementRegistry {

    private final ConcurrentMap<Long, Set<SubscriptionMode>> requirements = new ConcurrentHashMap<>();

    public void require(long instrumentToken, SubscriptionMode mode) {
        requirements.compute(instrumentToken, (token, current) -> {
            Set<SubscriptionMode> updated = current == null
                    ? EnumSet.noneOf(SubscriptionMode.class)
                    : EnumSet.copyOf(current);
            updated.add(mode);
            return updated;
        });
    }

    public void release(long instrumentToken, SubscriptionMode mode) {
        requirements.computeIfPresent(instrumentToken, (token, current) -> {
            Set<SubscriptionMode> updated = EnumSet.copyOf(current);
            updated.remove(mode);
            return updated.isEmpty() ? null : updated;
        });
    }

    public Optional<SubscriptionMode> minimumRequiredMode(long instrumentToken) {
        Set<SubscriptionMode> modes = requirements.get(instrumentToken);
        return modes == null ? Optional.empty()
                : modes.stream().max((left, right) -> Integer.compare(left.getWireCode(), right.getWireCode()));
    }
}
