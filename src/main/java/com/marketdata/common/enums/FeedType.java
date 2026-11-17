package com.marketdata.common.enums;

public enum FeedType {
    LTP(8),             // 8 bytes: Token + LTP
    INDEX_QUOTE(32),    // 32 bytes: OHLC for spot index
    QUOTE(44),          // 44 bytes: LTP, OHLC, Volumes, ATP
    FULL(184),          // 184 bytes: Quote + 5-depth order book
    FULL_DERIVATIVE(188); // 188 bytes: Full 184 + Open Interest (4 bytes)

    private final int expectedWireBytes;

    FeedType(int expectedWireBytes) {
        this.expectedWireBytes = expectedWireBytes;
    }

    public int getExpectedWireBytes() {
        return expectedWireBytes;
    }
}