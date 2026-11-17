package com.marketdata.publishing.serializer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.publishing.model.MarketEventEnvelope;
import org.apache.kafka.common.errors.SerializationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
public class NormalizedTickSerializer implements MarketEventSerializer<MarketEventEnvelope<NormalizedTick>> {

    private static final Logger log = LoggerFactory.getLogger(NormalizedTickSerializer.class);
    private final ObjectMapper objectMapper;

    public NormalizedTickSerializer(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {}

    @Override
    public byte[] serialize(String topic, MarketEventEnvelope<NormalizedTick> data) {
        if (data == null) {
            return null;
        }
        try {
            return objectMapper.writeValueAsBytes(data);
        } catch (Exception e) {
            log.error("Failed to serialize NormalizedTick event for token: {}", data.metadata().instrumentToken(), e);
            throw new SerializationException("Error serializing NormalizedTick JSON", e);
        }
    }

    @Override
    public void close() {}

    @Override
    public String getContentType() {
        return "application/json";
    }
}