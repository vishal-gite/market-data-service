package com.marketdata.publishing.schema;

import com.marketdata.publishing.model.EventMetadata;
import com.marketdata.publishing.model.EventType;
import com.marketdata.publishing.model.MarketEventEnvelope;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

class MarketEventSchemaRegistryTest {

    private final MarketEventSchemaRegistry registry = new MarketEventSchemaRegistry();

    @Test
    void registersEveryDeclaredEventType() {
        for (EventType eventType : EventType.values()) {
            assertDoesNotThrow(() -> registry.validateOrThrow(envelope(eventType, eventType.getCurrentSchemaVersion())));
        }
    }

    @Test
    void rejectsUnsupportedMajorVersion() {
        assertThrows(IllegalStateException.class, () ->
                registry.validateOrThrow(envelope(EventType.CANDLE_FIVE_MINUTE, 2)));
    }

    private MarketEventEnvelope<String> envelope(EventType eventType, int schemaVersion) {
        EventMetadata metadata = new EventMetadata(
                UUID.randomUUID(),
                eventType,
                schemaVersion,
                123L,
                Instant.EPOCH,
                1L,
                "test-trace",
                "test-instance",
                null
        );
        return new MarketEventEnvelope<>(metadata, "test-payload");
    }
}
