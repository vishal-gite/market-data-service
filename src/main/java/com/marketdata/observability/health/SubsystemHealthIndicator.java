package com.marketdata.observability.health;

import org.springframework.boot.actuate.health.Health;

public interface SubsystemHealthIndicator {
    String getSubsystemName();
    Health checkHealth();
}