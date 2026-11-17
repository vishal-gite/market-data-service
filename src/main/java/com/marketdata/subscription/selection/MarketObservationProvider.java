package com.marketdata.subscription.selection;

import java.util.Optional;

public interface MarketObservationProvider {
    Optional<LiquidityObservation> latest(long instrumentToken);
}
