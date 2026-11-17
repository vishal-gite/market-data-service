package com.marketdata.publishing.circuitbreaker;

public enum CircuitBreakerState {
    CLOSED,    // Healthy: Normal publishing to Kafka
    OPEN,      // Tripped: Broker failing, redirecting to local fallback
    HALF_OPEN  // Probing: Sending trial canary packets to test recovery
}