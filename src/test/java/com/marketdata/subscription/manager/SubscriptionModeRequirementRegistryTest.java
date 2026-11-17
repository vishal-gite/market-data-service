package com.marketdata.subscription.manager;

import com.marketdata.subscription.model.SubscriptionMode;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SubscriptionModeRequirementRegistryTest {

    @Test
    void requestedModeCanUpgradeOrDowngradeWhenNoConsumerPinsIt() {
        SubscriptionModeResolver resolver = new SubscriptionModeResolver(new SubscriptionModeRequirementRegistry());

        assertEquals(SubscriptionMode.FULL,
                resolver.resolveOptimalMode(42L, SubscriptionMode.LTP, SubscriptionMode.FULL));
        assertEquals(SubscriptionMode.LTP,
                resolver.resolveOptimalMode(42L, SubscriptionMode.FULL, SubscriptionMode.LTP));
    }

    @Test
    void activeConsumerRequirementPreventsUnsafeDowngrade() {
        SubscriptionModeRequirementRegistry requirements = new SubscriptionModeRequirementRegistry();
        SubscriptionModeResolver resolver = new SubscriptionModeResolver(requirements);
        requirements.require(42L, SubscriptionMode.FULL);

        assertEquals(SubscriptionMode.FULL,
                resolver.resolveOptimalMode(42L, SubscriptionMode.FULL, SubscriptionMode.LTP));

        requirements.release(42L, SubscriptionMode.FULL);
        assertTrue(requirements.minimumRequiredMode(42L).isEmpty());
        assertEquals(SubscriptionMode.LTP,
                resolver.resolveOptimalMode(42L, SubscriptionMode.FULL, SubscriptionMode.LTP));
    }

    @Test
    void strongestOfMultipleConsumerRequirementsWins() {
        SubscriptionModeRequirementRegistry requirements = new SubscriptionModeRequirementRegistry();
        requirements.require(42L, SubscriptionMode.LTP);
        requirements.require(42L, SubscriptionMode.QUOTE);

        assertEquals(SubscriptionMode.QUOTE, requirements.minimumRequiredMode(42L).orElseThrow());
    }
}
