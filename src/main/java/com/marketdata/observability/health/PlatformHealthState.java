package com.marketdata.observability.health;

public enum PlatformHealthState {
    HEALTHY(true, "All data ingestion and streaming channels operational"),
    DEGRADED(true, "Secondary subsystem impaired but core ingestion streaming active"),
    AUTH_REQUIRED(false, "Broker access token expired or invalid; manual login needed"),
    FEED_DOWN(false, "WebSocket disconnected or broker feed dead"),
    FATAL(false, "Critical infrastructure failure (Database/Kafka unavailable)");

    private final boolean isOperational;
    private final String description;

    PlatformHealthState(boolean isOperational, String description) {
        this.isOperational = isOperational;
        this.description = description;
    }

    public boolean isOperational() {
        return isOperational;
    }

    public String getDescription() {
        return description;
    }
}