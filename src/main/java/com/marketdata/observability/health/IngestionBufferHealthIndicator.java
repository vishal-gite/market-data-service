package com.marketdata.observability.health;

import com.marketdata.ingestion.buffer.IngestionRingBuffer;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

@Component
public class IngestionBufferHealthIndicator implements HealthIndicator, SubsystemHealthIndicator {

    private final IngestionRingBuffer ringBuffer;

    public IngestionBufferHealthIndicator(IngestionRingBuffer ringBuffer) {
        this.ringBuffer = ringBuffer;
    }

    @Override
    public String getSubsystemName() {
        return "ingestion-ring-buffer";
    }

    @Override
    public Health health() {
        return checkHealth();
    }

    @Override
    public Health checkHealth() {
        int size = ringBuffer.size();
        int capacity = ringBuffer.capacity();
        long dropped = ringBuffer.droppedCount();
        double utilization = ((double) size / capacity) * 100.0;

        Health.Builder builder = utilization > 95.0 ? Health.down() :
                (utilization > 80.0 ? Health.status("DEGRADED") : Health.up());

        return builder
                .withDetail("bufferSize", size)
                .withDetail("capacity", capacity)
                .withDetail("utilizationPercent", String.format("%.2f%%", utilization))
                .withDetail("totalDroppedPackets", dropped)
                .build();
    }
}