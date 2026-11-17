package com.marketdata.subscription.model;

public enum SubscriptionMode {
    LTP(1),       // 8 bytes: Token + LTP
    QUOTE(2),     // Quote fields without depth or OI
    FULL(3);      // Quote fields, OI and five-level bid/ask market depth

    private final int wireCode;

    SubscriptionMode(int wireCode) {
        this.wireCode = wireCode;
    }

    public int getWireCode() {
        return wireCode;
    }

    public boolean isHigherThan(SubscriptionMode other) {
        return this.wireCode > other.wireCode;
    }
}