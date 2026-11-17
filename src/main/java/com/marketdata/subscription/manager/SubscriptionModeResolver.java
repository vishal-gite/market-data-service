package com.marketdata.subscription.manager;

import com.marketdata.subscription.model.SubscriptionMode;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class SubscriptionModeResolver {

    private final SubscriptionModeRequirementRegistry requirements;

    public SubscriptionModeResolver() {
        this.requirements = null;
    }

    @Autowired
    public SubscriptionModeResolver(SubscriptionModeRequirementRegistry requirements) {
        this.requirements = requirements;
    }

    /** Resolves to the requested mode unless an active consumer requires a higher mode. */
    public SubscriptionMode resolveOptimalMode(SubscriptionMode existing, SubscriptionMode requested) {
        return resolveOptimalMode(existing, requested, null);
    }

    public SubscriptionMode resolveOptimalMode(
            SubscriptionMode existing,
            SubscriptionMode requested,
            SubscriptionMode minimumRequired
    ) {
        SubscriptionMode desired = requested == null ? existing : requested;
        if (desired == null) return minimumRequired;
        if (minimumRequired != null && minimumRequired.isHigherThan(desired)) {
            return minimumRequired;
        }
        return desired;
    }

    public SubscriptionMode resolveOptimalMode(
            long instrumentToken,
            SubscriptionMode existing,
            SubscriptionMode requested
    ) {
        SubscriptionMode required = requirements == null ? null
                : requirements.minimumRequiredMode(instrumentToken).orElse(null);
        return resolveOptimalMode(existing, requested, required);
    }
}