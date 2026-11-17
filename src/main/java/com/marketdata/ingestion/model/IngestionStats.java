package com.marketdata.ingestion.model;

public record IngestionStats(
        int currentBufferSize,
        int bufferCapacity,
        long totalDroppedFrames,
        double bufferUtilizationPercentage
) {}