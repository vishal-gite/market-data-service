package com.marketdata.common.enums;

public enum Exchange {
    NSE("National Stock Exchange of India", true),
    NFO("NSE Futures and Options", true),
    BSE("Bombay Stock Exchange", false),
    BFO("BSE Futures and Options", false),
    MCX("Multi Commodity Exchange of India", true);

    private final String description;
    private final boolean isSupported;

    Exchange(String description, boolean isSupported) {
        this.description = description;
        this.isSupported = isSupported;
    }

    public String getDescription() {
        return description;
    }

    public boolean isSupported() {
        return isSupported;
    }

    public static Exchange fromCode(String code) {
        for (Exchange e : values()) {
            if (e.name().equalsIgnoreCase(code)) {
                return e;
            }
        }
        throw new IllegalArgumentException("Unknown or unsupported exchange: " + code);
    }
}