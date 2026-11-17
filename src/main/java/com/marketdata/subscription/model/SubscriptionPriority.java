package com.marketdata.subscription.model;

public enum SubscriptionPriority {
    CRITICAL_SPOT(100),       // Nifty, BankNifty underlying spot indices
    ACTIVE_FUTURES(90),       // Current month near-the-money futures
    CORE_OPTION_COVERAGE(85),
    ATM_OPTIONS(80),          // Strikes within ATM +/- 2 intervals
    NEAR_OTM_OPTIONS(60),     // Strikes within ATM +/- 5 intervals
    FAR_OTM_OPTIONS(30),      // Tail strikes for margin benefit
    EXTENDED_COVERAGE(25),
    LOW_COST_MONITORING(10),
    MANUAL_AD_HOC(50);        // Operator added manual tokens

    private final int weight;

    SubscriptionPriority(int weight) {
        this.weight = weight;
    }

    public int getWeight() {
        return weight;
    }
}