package com.marketdata.ingestion.model;

public record RawDepthLevel(
        int quantity,
        long priceInPaise,
        int orders
) {}