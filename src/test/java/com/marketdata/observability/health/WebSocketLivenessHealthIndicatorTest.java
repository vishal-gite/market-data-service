package com.marketdata.observability.health;

import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.health.Status;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.junit.jupiter.api.Assertions.assertEquals;

class WebSocketLivenessHealthIndicatorTest {

    @Test
    void reportsDisconnectedUntilConnectionAndFrameAreObserved() {
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        WebSocketLivenessHealthIndicator indicator = new WebSocketLivenessHealthIndicator(
                Clock.fixed(Instant.EPOCH, ZoneOffset.UTC), meterRegistry, 15
        );

        assertEquals(Status.DOWN, indicator.health().getStatus());

        indicator.updateConnectionState(true);
        indicator.recordPacketReceived();

        assertEquals(Status.UP, indicator.health().getStatus());
        assertEquals(1.0, meterRegistry.get("marketdata.websocket.connected").gauge().value());
        indicator.updateConnectionState(false);
        assertEquals(Status.DOWN, indicator.health().getStatus());
        assertEquals(1.0, meterRegistry.counter("marketdata.websocket.frames.received").count());
        assertEquals(0.0, meterRegistry.get("marketdata.websocket.connected").gauge().value());
        meterRegistry.close();
    }
}
