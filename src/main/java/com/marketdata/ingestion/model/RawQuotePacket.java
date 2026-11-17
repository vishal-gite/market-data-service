package com.marketdata.ingestion.model;

import java.time.Instant;

public record RawQuotePacket(
        long instrumentToken,
        RawTickType tickType,
        long lastPricePaise,
        int lastTradedQuantity,
        long averageTradedPricePaise,
        long volumeTraded,
        int totalBuyQuantity,
        int totalSellQuantity,
        long openPricePaise,
        long highPricePaise,
        long lowPricePaise,
        long closePricePaise,
        long openInterest,
        long openInterestDayHigh,
        long openInterestDayLow,
        Instant exchangeTimestamp,
        RawMarketDepth depth,
        long ingressNanos
) {}