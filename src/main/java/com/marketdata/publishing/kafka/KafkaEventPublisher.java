package com.marketdata.publishing.kafka;

import com.marketdata.publishing.model.MarketEventEnvelope;
import com.marketdata.publishing.model.PublishReceipt;

import java.util.concurrent.CompletableFuture;

public interface KafkaEventPublisher<T> {
    CompletableFuture<PublishReceipt> publish(MarketEventEnvelope<T> envelope);
}