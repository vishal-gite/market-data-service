package com.marketdata.publishing.circuitbreaker;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

@Component
public class PublisherCircuitBreaker {

    private static final Logger log = LoggerFactory.getLogger(PublisherCircuitBreaker.class);

    private final int failureThreshold;
    private final Duration recoveryTimeout;
    private final Clock clock;

    private final AtomicReference<CircuitBreakerState> state = new AtomicReference<>(CircuitBreakerState.CLOSED);
    private final AtomicInteger consecutiveFailures = new AtomicInteger(0);
    private final AtomicReference<Instant> lastStateChangeTimestamp;

    public PublisherCircuitBreaker(
            @Value("${marketdata.publishing.circuit-breaker.failure-threshold:50}") int failureThreshold,
            @Value("${marketdata.publishing.circuit-breaker.recovery-timeout-ms:10000}") long recoveryTimeoutMs,
            Clock clock
    ) {
        this.failureThreshold = failureThreshold;
        this.recoveryTimeout = Duration.ofMillis(recoveryTimeoutMs);
        this.clock = clock;
        this.lastStateChangeTimestamp = new AtomicReference<>(clock.instant());
    }

    public boolean allowExecution() {
        CircuitBreakerState currentState = state.get();

        if (currentState == CircuitBreakerState.CLOSED) {
            return true;
        }

        Instant now = clock.instant();
        Instant lastChange = lastStateChangeTimestamp.get();

        if (currentState == CircuitBreakerState.OPEN) {
            if (now.isAfter(lastChange.plus(recoveryTimeout))) {
                if (state.compareAndSet(CircuitBreakerState.OPEN, CircuitBreakerState.HALF_OPEN)) {
                    lastStateChangeTimestamp.set(now);
                    log.warn("PUBLISHER CIRCUIT BREAKER: Transitioning from OPEN to HALF_OPEN probe state");
                    return true;
                }
            }
            return false;
        }

        // HALF_OPEN allows canary traffic
        return true;
    }

    public void recordSuccess() {
        consecutiveFailures.set(0);
        if (state.get() == CircuitBreakerState.HALF_OPEN) {
            if (state.compareAndSet(CircuitBreakerState.HALF_OPEN, CircuitBreakerState.CLOSED)) {
                lastStateChangeTimestamp.set(clock.instant());
                log.info("PUBLISHER CIRCUIT BREAKER RECOVERED: Resetting to CLOSED state");
            }
        }
    }

    public void recordFailure() {
        int failures = consecutiveFailures.incrementAndGet();
        if (failures >= failureThreshold) {
            if (state.compareAndSet(CircuitBreakerState.CLOSED, CircuitBreakerState.OPEN) ||
                    state.compareAndSet(CircuitBreakerState.HALF_OPEN, CircuitBreakerState.OPEN)) {
                lastStateChangeTimestamp.set(clock.instant());
                log.error("CRITICAL: PUBLISHER CIRCUIT BREAKER TRIPPED TO OPEN! Consecutive Kafka failures: {}", failures);
            }
        }
    }

    public CircuitBreakerState getState() {
        return state.get();
    }
}