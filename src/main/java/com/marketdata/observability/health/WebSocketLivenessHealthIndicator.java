package com.marketdata.observability.health;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

@Component
public class WebSocketLivenessHealthIndicator implements HealthIndicator, SubsystemHealthIndicator {

    private final Clock clock;
    private final Duration maxSilenceDuration;
    private final AtomicReference<Instant> lastPacketReceiptTime;
    private final AtomicLong lastPacketReceiptTimestampMs = new AtomicLong();
    private final Counter receivedFrames;
    private volatile boolean isConnected = false;

    public WebSocketLivenessHealthIndicator(
            Clock clock,
            MeterRegistry meterRegistry,
            @Value("${marketdata.health.websocket-max-silence-seconds:15}") long silenceSeconds
    ) {
        this.clock = clock;
        this.maxSilenceDuration = Duration.ofSeconds(silenceSeconds);
        this.lastPacketReceiptTime = new AtomicReference<>(clock.instant());
        this.receivedFrames = Counter.builder("marketdata.websocket.frames.received")
                .description("Total binary WebSocket frames received")
                .register(meterRegistry);
        Gauge.builder("marketdata.websocket.connected", this, indicator -> indicator.isConnected ? 1 : 0)
                .description("Whether at least one Kite WebSocket is connected")
                .register(meterRegistry);
        Gauge.builder("marketdata.websocket.frame.last.received.timestamp.epoch.millis",
                        lastPacketReceiptTimestampMs, AtomicLong::get)
                .description("Epoch-millisecond timestamp of the last binary WebSocket frame")
                .register(meterRegistry);
    }

    public void recordPacketReceived() {
        Instant receivedAt = clock.instant();
        lastPacketReceiptTime.set(receivedAt);
        lastPacketReceiptTimestampMs.set(receivedAt.toEpochMilli());
        receivedFrames.increment();
    }

    public void updateConnectionState(boolean connected) {
        this.isConnected = connected;
    }

    @Override
    public String getSubsystemName() {
        return "websocket-feed";
    }

    @Override
    public Health health() {
        return checkHealth();
    }

    @Override
    public Health checkHealth() {
        if (!isConnected) {
            return Health.down()
                    .withDetail("state", "DISCONNECTED")
                    .withDetail("message", "WebSocket client is disconnected from broker")
                    .build();
        }

        Instant lastTime = lastPacketReceiptTime.get();
        Duration silence = Duration.between(lastTime, clock.instant());

        if (silence.compareTo(maxSilenceDuration) > 0) {
            return Health.down()
                    .withDetail("state", "FEED_STALLED")
                    .withDetail("lastPacketReceived", lastTime.toString())
                    .withDetail("silenceDurationSeconds", silence.toSeconds())
                    .withDetail("message", "No market packets received within maximum silence threshold")
                    .build();
        }

        return Health.up()
                .withDetail("state", "STREAMING_ACTIVE")
                .withDetail("lastPacketReceived", lastTime.toString())
                .withDetail("silenceDurationMs", silence.toMillis())
                .build();
    }
}