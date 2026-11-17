package com.marketdata.historical.dhan;

import com.marketdata.config.application.ApplicationProperties;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

@Component("dhanHistoricalProvider")
public class DhanHistoricalProviderHealthIndicator implements HealthIndicator {
    private final ApplicationProperties properties;

    public DhanHistoricalProviderHealthIndicator(ApplicationProperties properties) {
        this.properties = properties;
    }

    @Override
    public Health health() {
        boolean selected = "dhan".equalsIgnoreCase(properties.provider().historicalSelection());
        var config = properties.provider().dhan();
        if (!selected || !config.enabled()) {
            return Health.up().withDetail("state", "disabled").withDetail("externalCheck", false).build();
        }
        boolean configured = properties.isDhanHistoricalConfigurationValid();
        if (!configured) {
            return Health.outOfService().withDetail("state", "misconfigured")
                    .withDetail("externalCheck", false).build();
        }
        return Health.up().withDetail("state", "configured")
                .withDetail("externalCheck", false).build();
    }
}
