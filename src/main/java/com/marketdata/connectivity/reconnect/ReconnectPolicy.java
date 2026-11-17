package com.marketdata.connectivity.reconnect;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

public record ReconnectPolicy(
        Duration minBackoff,
        Duration maxBackoff,
        int maxAttempts
) {
    public static ReconnectPolicy defaultPolicy() {
        return new ReconnectPolicy(Duration.ofMillis(500), Duration.ofSeconds(10), Integer.MAX_VALUE);
    }

    /**
     * Calculates backoff with Full Jitter: Sleep = rand(0, min(maxBackoff, minBackoff * 2^attempt))
     */
    public Duration computeBackoff(long attempt) {
        long minMs = minBackoff.toMillis();
        long maxMs = maxBackoff.toMillis();

        // Calculate exponential factor safely avoiding overflow
        long expFactor = minMs * (1L << Math.min(attempt, 20));
        long ceiling = Math.min(maxMs, expFactor);

        long jitteredMs = ThreadLocalRandom.current().nextLong(minMs, Math.max(minMs + 1, ceiling + 1));
        return Duration.ofMillis(jitteredMs);
    }
}