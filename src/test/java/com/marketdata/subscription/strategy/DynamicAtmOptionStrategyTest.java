package com.marketdata.subscription.strategy;

import com.marketdata.common.constants.ExchangeConstants;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.OptionType;
import com.marketdata.instrument.resolver.InstrumentResolver;
import com.marketdata.normalization.model.TimestampSource;
import com.marketdata.subscription.model.SubscriptionTarget;
import com.marketdata.subscription.selection.SelectionProperties;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class DynamicAtmOptionStrategyTest {

    @Test
    void validatedIndexTicksDriveAtmCallsAndPutsAndIgnoreExpiredContracts() {
        InstrumentResolver resolver = mock(InstrumentResolver.class);
        DynamicAtmOptionStrategy strategy = new DynamicAtmOptionStrategy(resolver, new SelectionProperties());
        LocalDate today = LocalDate.now();
        LocalDate expired = today.minusDays(1);
        LocalDate expiry = today.plusDays(3);

        List<DerivativeContract> niftyChain = chain("NIFTY", expiry, 22000, 22100, 22200, 1000);
        List<DerivativeContract> bankChain = chain("BANKNIFTY", expiry, 48000, 48100, 48200, 2000);
        when(resolver.getAvailableExpiries("NIFTY")).thenReturn(List.of(expired, expiry));
        when(resolver.getAvailableExpiries("BANKNIFTY")).thenReturn(List.of(expired, expiry));
        when(resolver.getActiveOptionChain("NIFTY", expiry)).thenReturn(niftyChain);
        when(resolver.getActiveOptionChain("BANKNIFTY", expiry)).thenReturn(bankChain);

        strategy.updateSpotPriceFromTick(indexTick(ExchangeConstants.TOKEN_NIFTY_50, "22035"));
        strategy.updateSpotPriceFromTick(indexTick(ExchangeConstants.TOKEN_NIFTY_BANK, "48035"));

        Set<SubscriptionTarget> initialTargets = strategy.resolveTargets();
        assertEquals(Set.of(1000L, 1001L, 2000L, 2001L), tokens(initialTargets));
        assertEquals(Set.of(expiry), initialTargets.stream().map(SubscriptionTarget::expiry).collect(Collectors.toSet()));

        strategy.updateSpotPriceFromTick(indexTick(ExchangeConstants.TOKEN_NIFTY_50, "22130"));

        Set<SubscriptionTarget> rolledTargets = strategy.resolveTargets();
        assertEquals(Set.of(1002L, 1003L, 2000L, 2001L), tokens(rolledTargets));
    }

    private static NormalizedTick indexTick(long token, String price) {
        return NormalizedTick.withoutDepth(
                token, java.time.Instant.now(), new BigDecimal(price), null, null, null,
                null, null, null, null, TimestampSource.INGRESS_FALLBACK
        );
    }

    private static List<DerivativeContract> chain(
            String underlying,
            LocalDate expiry,
            long firstStrike,
            long secondStrike,
            long thirdStrike,
            long firstToken
    ) {
        long[] strikes = {firstStrike, secondStrike, thirdStrike};
        java.util.ArrayList<DerivativeContract> contracts = new java.util.ArrayList<>();
        for (int i = 0; i < strikes.length; i++) {
            for (OptionType type : List.of(OptionType.CE, OptionType.PE)) {
                long token = firstToken + i * 2 + (type == OptionType.PE ? 1 : 0);
                contracts.add(new DerivativeContract(
                        token, UUID.randomUUID(), underlying, expiry, BigDecimal.valueOf(strikes[i]),
                        type, 25, new BigDecimal("0.05"), "OPTIONS",
                        underlying + expiry.toString() + strikes[i] + type.name(), "NFO"
                ));
            }
        }
        return List.copyOf(contracts);
    }

    private static Set<Long> tokens(Set<SubscriptionTarget> targets) {
        return targets.stream().map(SubscriptionTarget::instrumentToken).collect(Collectors.toSet());
    }
}
