package com.marketdata.publishing.model;

import java.util.Objects;

public record MarketEventEnvelope<T>(
        EventMetadata metadata,
        T payload
) {
    public MarketEventEnvelope {
        Objects.requireNonNull(metadata, "metadata cannot be null");
        Objects.requireNonNull(payload, "payload cannot be null");
    }
}