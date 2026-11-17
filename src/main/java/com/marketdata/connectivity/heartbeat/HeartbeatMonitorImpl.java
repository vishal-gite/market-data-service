package com.marketdata.connectivity.heartbeat;

import com.marketdata.connectivity.model.ConnectionIdentifier;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class HeartbeatMonitorImpl implements HeartbeatMonitor {

    private final Clock clock;
    private final Map<ConnectionIdentifier, Instant> activityTimestamps = new ConcurrentHashMap<>();

    public HeartbeatMonitorImpl(Clock clock) {
        this.clock = clock;
    }

    @Override
    public void recordActivity(ConnectionIdentifier connectionId) {
        activityTimestamps.put(connectionId, clock.instant());
    }

    @Override
    public Instant getLastActivity(ConnectionIdentifier connectionId) {
        return activityTimestamps.getOrDefault(connectionId, Instant.EPOCH);
    }

    @Override
    public Duration getSilenceDuration(ConnectionIdentifier connectionId) {
        Instant last = activityTimestamps.get(connectionId);
        if (last == null) {
            return Duration.ofDays(365);
        }
        return Duration.between(last, clock.instant());
    }

    @Override
    public boolean isStalled(ConnectionIdentifier connectionId, Duration threshold) {
        return getSilenceDuration(connectionId).compareTo(threshold) > 0;
    }
}