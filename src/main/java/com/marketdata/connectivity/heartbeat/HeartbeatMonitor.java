package com.marketdata.connectivity.heartbeat;

import com.marketdata.connectivity.model.ConnectionIdentifier;

import java.time.Duration;
import java.time.Instant;

public interface HeartbeatMonitor {
    void recordActivity(ConnectionIdentifier connectionId);
    Instant getLastActivity(ConnectionIdentifier connectionId);
    Duration getSilenceDuration(ConnectionIdentifier connectionId);
    boolean isStalled(ConnectionIdentifier connectionId, Duration threshold);
}