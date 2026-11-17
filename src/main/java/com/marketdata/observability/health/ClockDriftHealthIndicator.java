package com.marketdata.observability.health;

import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Instant;

@Component
public class ClockDriftHealthIndicator implements HealthIndicator, SubsystemHealthIndicator {

    private final Clock clock;

    public ClockDriftHealthIndicator(Clock clock) {
        this.clock = clock;
    }

    @Override
    public String getSubsystemName() {
        return "system-clock-synchronization";
    }

    @Override
    public Health health() {
        return checkHealth();
    }

    @Override
    public Health checkHealth() {
        long localMillis = System.currentTimeMillis();
        long clockMillis = clock.millis();
        long skew = Math.abs(localMillis - clockMillis);

        if (skew > 500) {
            return Health.down()
                    .withDetail("skewMs", skew)
                    .withDetail("status", "Local clock drift exceeds maximum allowed tolerance")
                    .build();
        }

        return Health.up()
                .withDetail("skewMs", skew)
                .withDetail("currentUtc", Instant.ofEpochMilli(localMillis).toString())
                .build();
    }
}