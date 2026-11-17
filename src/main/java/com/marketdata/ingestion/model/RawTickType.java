package com.marketdata.ingestion.model;

public enum RawTickType {
    INDEX_QUOTE(8),
    LTP(8),
    QUOTE(44),
    FULL_68(184),
    FULL_OI(188),
    UNKNOWN(0);

    private final int packetLength;

    RawTickType(int packetLength) {
        this.packetLength = packetLength;
    }

    public int getPacketLength() {
        return packetLength;
    }

    public static RawTickType fromLength(int length) {
        return switch (length) {
            case 8 -> LTP;
            case 28, 32 -> INDEX_QUOTE;
            case 44 -> QUOTE;
            case 184 -> FULL_68;
            case 188 -> FULL_OI;
            default -> UNKNOWN;
        };
    }
}