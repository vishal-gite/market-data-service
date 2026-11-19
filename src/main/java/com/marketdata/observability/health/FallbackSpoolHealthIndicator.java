package com.marketdata.observability.health;

import com.marketdata.publishing.dlq.FallbackDiskSpooler;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

/**
 * Surfaces the emergency fallback disk spool's write health (finding D3). This is the
 * last line of defense for events that already failed to publish to Kafka: if a write
 * here also fails there is nowhere left for the event to go, so this indicator must
 * report DOWN rather than let the condition stay buried in logs.
 */
@Component
public class FallbackSpoolHealthIndicator implements HealthIndicator, SubsystemHealthIndicator {

    private final FallbackDiskSpooler diskSpooler;

    public FallbackSpoolHealthIndicator(FallbackDiskSpooler diskSpooler) {
        this.diskSpooler = diskSpooler;
    }

    @Override
    public String getSubsystemName() {
        return "fallback-disk-spool";
    }

    @Override
    public Health health() {
        return checkHealth();
    }

    @Override
    public Health checkHealth() {
        if (diskSpooler.lastWriteFailed()) {
            return Health.down()
                    .withDetail("status", "Emergency fallback disk spool write failed. Events may be at risk of loss.")
                    .withDetail("consecutiveFailures", diskSpooler.consecutiveFailures())
                    .withDetail("totalFailures", diskSpooler.totalFailures())
                    .withDetail("lastFailure", diskSpooler.lastFailureDetail())
                    .build();
        }
        return Health.up()
                .withDetail("status", "Fallback disk spool accepting writes")
                .withDetail("totalSuccesses", diskSpooler.totalSuccesses())
                .build();
    }
}
