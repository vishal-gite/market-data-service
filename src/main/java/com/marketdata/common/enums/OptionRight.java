package com.marketdata.common.enums;

public enum OptionRight {
    CE("Call Option"),
    PE("Put Option");

    private final String description;

    OptionRight(String description) {
        this.description = description;
    }

    public String getDescription() {
        return description;
    }

    public static OptionRight fromString(String val) {
        if ("CE".equalsIgnoreCase(val) || "CALL".equalsIgnoreCase(val)) return CE;
        if ("PE".equalsIgnoreCase(val) || "PUT".equalsIgnoreCase(val)) return PE;
        throw new IllegalArgumentException("Invalid option right value: " + val);
    }
}