package com.marketdata.observability.health;

import com.marketdata.publishing.circuitbreaker.CircuitBreakerState;
import com.marketdata.publishing.circuitbreaker.PublisherCircuitBreaker;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

@Component
public class KafkaEgressHealthIndicator implements HealthIndicator, SubsystemHealthIndicator {

    private final PublisherCircuitBreaker circuitBreaker;

    public KafkaEgressHealthIndicator(PublisherCircuitBreaker circuitBreaker) {
        this.circuitBreaker = circuitBreaker;
    }

    @Override
    public String getSubsystemName() {
        return "kafka-egress";
    }

    @Override
    public Health health() {
        return checkHealth();
    }

    @Override
    public Health checkHealth() {
        CircuitBreakerState state = circuitBreaker.getState();

        return switch (state) {
            case CLOSED -> Health.up()
                    .withDetail("circuitBreaker", "CLOSED")
                    .withDetail("status", "Healthy egress stream to Kafka")
                    .build();
            case HALF_OPEN -> Health.status("DEGRADED")
                    .withDetail("circuitBreaker", "HALF_OPEN")
                    .withDetail("status", "Probing broker recovery with canary packets")
                    .build();
            case OPEN -> Health.down()
                    .withDetail("circuitBreaker", "OPEN")
                    .withDetail("status", "Kafka down. Spooling events to fallback disk storage")
                    .build();
        };
    }
}