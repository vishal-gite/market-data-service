package com.marketdata.publishing.model;

public enum EventType {
    TICK_NORMALIZED("marketdata.ticks.normalized", 1),
    CANDLE_ONE_MINUTE("marketdata.candles.1m", 1),
    CANDLE_FIVE_MINUTE("marketdata.candles.5m", 1),
    CANDLE_FIFTEEN_MINUTE("marketdata.candles.15m", 1),
    CANDLE_HIGHER_TIMEFRAME("marketdata.candles.htf", 1),
    CANDLE_CORRECTED("marketdata.candles.corrected", 1),
    SYSTEM_MARKET_STATE("marketdata.system.events", 1),
    QUALITY_QUARANTINE("marketdata.quality.dlq", 1);

    private final String defaultTopic;
    private final int currentSchemaVersion;

    EventType(String defaultTopic, int currentSchemaVersion) {
        this.defaultTopic = defaultTopic;
        this.currentSchemaVersion = currentSchemaVersion;
    }

    public String getDefaultTopic() {
        return defaultTopic;
    }

    public int getCurrentSchemaVersion() {
        return currentSchemaVersion;
    }
}