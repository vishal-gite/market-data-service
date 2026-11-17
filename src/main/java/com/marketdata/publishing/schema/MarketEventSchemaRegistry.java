package com.marketdata.publishing.schema;

import com.marketdata.publishing.model.EventType;
import com.marketdata.publishing.model.MarketEventEnvelope;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class MarketEventSchemaRegistry implements PayloadValidator {

    private static final Logger log = LoggerFactory.getLogger(MarketEventSchemaRegistry.class);

    private final Map<EventType, SchemaVersion> registeredSchemas = new ConcurrentHashMap<>();

    public MarketEventSchemaRegistry() {
        registeredSchemas.put(EventType.TICK_NORMALIZED, new SchemaVersion(1, 0, 0));
        registeredSchemas.put(EventType.CANDLE_ONE_MINUTE, new SchemaVersion(1, 0, 0));
        registeredSchemas.put(EventType.CANDLE_FIVE_MINUTE, new SchemaVersion(1, 0, 0));
        registeredSchemas.put(EventType.CANDLE_FIFTEEN_MINUTE, new SchemaVersion(1, 0, 0));
        registeredSchemas.put(EventType.CANDLE_HIGHER_TIMEFRAME, new SchemaVersion(1, 0, 0));
        registeredSchemas.put(EventType.CANDLE_CORRECTED, new SchemaVersion(1, 0, 0));
        registeredSchemas.put(EventType.SYSTEM_MARKET_STATE, new SchemaVersion(1, 0, 0));
        registeredSchemas.put(EventType.QUALITY_QUARANTINE, new SchemaVersion(1, 0, 0));
    }

    @Override
    public <T> void validateOrThrow(MarketEventEnvelope<T> envelope) {
        EventType type = envelope.metadata().eventType();
        SchemaVersion expected = registeredSchemas.get(type);

        if (expected == null) {
            log.error("Rejecting event: Unregistered schema event type {}", type);
            throw new IllegalArgumentException("Unregistered schema for event type: " + type);
        }

        if (envelope.metadata().schemaVersion() != expected.major()) {
            log.error("Schema incompatibility! Expected major {}, provided {}",
                    expected.major(), envelope.metadata().schemaVersion());
            throw new IllegalStateException("Incompatible schema version: " + envelope.metadata().schemaVersion());
        }
    }
}