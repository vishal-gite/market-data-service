package com.marketdata.publishing.serializer;

import org.apache.kafka.common.serialization.Serializer;

public interface MarketEventSerializer<T> extends Serializer<T> {
    String getContentType();
}