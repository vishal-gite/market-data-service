package com.marketdata.quality.anomaly;

import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class PriceVelocityTracker {

    private record VelocitySnapshot(BigDecimal price, long timestampNanos) {}

    private final ConcurrentHashMap<Long, VelocitySnapshot> snapshots = new ConcurrentHashMap<>();

    public BigDecimal calculateVelocityPercentPerSecond(long instrumentToken, BigDecimal currentPrice) {
        long nowNanos = System.nanoTime();
        VelocitySnapshot previous = snapshots.put(instrumentToken, new VelocitySnapshot(currentPrice, nowNanos));

        if (previous == null || previous.price().compareTo(BigDecimal.ZERO) <= 0) {
            return BigDecimal.ZERO;
        }

        long elapsedNanos = nowNanos - previous.timestampNanos();
        if (elapsedNanos <= 0) {
            return BigDecimal.ZERO;
        }

        double elapsedSeconds = elapsedNanos / 1_000_000_000.0;
        if (elapsedSeconds < 0.001) { // Avoid division by near-zero microseconds
            return BigDecimal.ZERO;
        }

        BigDecimal deltaPrice = currentPrice.subtract(previous.price()).abs();
        BigDecimal percentageChange = deltaPrice.divide(previous.price(), 6, RoundingMode.HALF_UP)
                .multiply(BigDecimal.valueOf(100));

        return percentageChange.divide(BigDecimal.valueOf(elapsedSeconds), 4, RoundingMode.HALF_UP);
    }
}