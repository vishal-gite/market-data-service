package com.marketdata.observability.logging;

import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class LoggingThrottleFilter {

    private final Clock clock;
    private final Duration throttleInterval;
    private final ConcurrentHashMap<String, Instant> lastLoggedMap = new ConcurrentHashMap<>();

    public LoggingThrottleFilter(Clock clock) {
        this.clock = clock;
        this.throttleInterval = Duration.ofSeconds(10); // Max 1 log per key per 10 seconds
    }

    public boolean shouldLog(String key) {
        Instant now = clock.instant();
        Instant lastTime = lastLoggedMap.get(key);

        if (lastTime == null || Duration.between(lastTime, now).compareTo(throttleInterval) > 0) {
            lastLoggedMap.put(key, now);
            return true;
        }

        return false;
    }
}