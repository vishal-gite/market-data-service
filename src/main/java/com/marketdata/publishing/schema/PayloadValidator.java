package com.marketdata.publishing.schema;

import com.marketdata.publishing.model.MarketEventEnvelope;

public interface PayloadValidator {
    <T> void validateOrThrow(MarketEventEnvelope<T> envelope);
}