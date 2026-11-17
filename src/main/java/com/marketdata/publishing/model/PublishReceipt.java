package com.marketdata.publishing.model;

import java.time.Instant;

public record PublishReceipt(
        long instrumentToken,
        String topic,
        int partition,
        long offset,
        long publishLatencyNanos,
        Instant acknowledgedAt
) {}