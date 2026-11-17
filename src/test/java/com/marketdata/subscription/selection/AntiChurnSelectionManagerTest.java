package com.marketdata.subscription.selection;

import com.marketdata.subscription.model.SubscriptionMode;
import com.marketdata.subscription.model.SubscriptionPriority;
import com.marketdata.subscription.model.SubscriptionRecord;
import com.marketdata.subscription.model.SubscriptionStatus;
import com.marketdata.subscription.model.SubscriptionTarget;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

class AntiChurnSelectionManagerTest {

    @Test
    void instrumentIdentityChangeByTokenBypassesAntiChurnDelay() {
        SelectionProperties properties = new SelectionProperties();
        AntiChurnSelectionManager manager = new AntiChurnSelectionManager(properties);
        SubscriptionTarget oldContract = target(99L, "OLD_CONTRACT");
        SubscriptionTarget newContract = target(99L, "NEW_CONTRACT");
        SubscriptionRecord existing = SubscriptionRecord.createInitial(oldContract, "WS_CONN_0")
                .withStatus(SubscriptionStatus.DISPATCHED, null);

        AntiChurnResult result = manager.apply(Set.of(newContract), List.of(existing),
                Instant.parse("2026-02-01T10:00:00Z"), LocalDate.of(2026, 2, 1));

        assertEquals(Set.of(newContract), result.targets());
        assertEquals("IMMEDIATE_RESELECTION_INSTRUMENT_IDENTITY_CHANGED",
                result.adjustedReasons().get(newContract.contractIdentity()));
    }

    private static SubscriptionTarget target(long token, String symbol) {
        return new SubscriptionTarget(token, symbol, "NSE", SubscriptionMode.QUOTE,
                SubscriptionPriority.EXTENDED_COVERAGE, "test",
                null, null, "NIFTY", LocalDate.of(2026, 2, 26), null,
                "CE", "NFO-OPT", 25, null, SubscriptionTier.T2_EXTENDED);
    }
}
