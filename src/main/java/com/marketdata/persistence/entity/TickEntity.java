package com.marketdata.persistence.entity;

import com.marketdata.common.models.OrderBookDepth;

import java.io.Serializable;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public record TickEntity(
        UUID tickId,
        Instant time,
        Instant systemIngressTimestamp,
        long instrumentToken,
        BigDecimal lastPrice,
        Integer lastTradedQuantity,
        Long volumeTraded,
        BigDecimal averageTradedPrice,
        Long openInterest,
        Long openInterestDayHigh,
        Long openInterestDayLow,
        Integer totalBuyQuantity,
        Integer totalSellQuantity,
        Instant exchangeTimestamp,
        OrderBookDepth marketDepth,
        // Phase 4: canonical instrument identity (Phase 1 mapping), nullable on a resolver
        // cache miss. Deliberately excluded from the tick_id fingerprint below -- dedup
        // identity is defined by the raw provider-observed fields, not by a derived
        // enrichment that can itself change (e.g. late mapping sync) without the
        // underlying tick being a different tick.
        String canonicalInstrumentId
) implements Serializable {
    private static final long serialVersionUID = 3L;

    public TickEntity {
        Objects.requireNonNull(time, "time cannot be null");
        Objects.requireNonNull(lastPrice, "lastPrice cannot be null");
        if (systemIngressTimestamp == null) {
            systemIngressTimestamp = time;
        }
        if (tickId == null) {
            tickId = computeDeterministicTickId(
                    instrumentToken,
                    time,
                    systemIngressTimestamp,
                    lastPrice,
                    lastTradedQuantity,
                    volumeTraded,
                    averageTradedPrice,
                    openInterest,
                    openInterestDayHigh,
                    openInterestDayLow,
                    totalBuyQuantity,
                    totalSellQuantity,
                    exchangeTimestamp,
                    marketDepth
            );
        }
    }

    public TickEntity(
            UUID tickId,
            Instant time,
            Instant systemIngressTimestamp,
            long instrumentToken,
            BigDecimal lastPrice,
            Integer lastTradedQuantity,
            Long volumeTraded,
            BigDecimal averageTradedPrice,
            Long openInterest,
            Long openInterestDayHigh,
            Long openInterestDayLow,
            Integer totalBuyQuantity,
            Integer totalSellQuantity,
            Instant exchangeTimestamp,
            OrderBookDepth marketDepth
    ) {
        this(tickId, time, systemIngressTimestamp, instrumentToken, lastPrice, lastTradedQuantity,
                volumeTraded, averageTradedPrice, openInterest, openInterestDayHigh, openInterestDayLow,
                totalBuyQuantity, totalSellQuantity, exchangeTimestamp, marketDepth, null);
    }

    public TickEntity(
            UUID tickId,
            Instant time,
            Instant systemIngressTimestamp,
            long instrumentToken,
            BigDecimal lastPrice,
            Integer lastTradedQuantity,
            Long volumeTraded,
            BigDecimal averageTradedPrice,
            Long openInterest,
            Long openInterestDayHigh,
            Long openInterestDayLow,
            Instant exchangeTimestamp,
            OrderBookDepth marketDepth
    ) {
        this(tickId, time, systemIngressTimestamp, instrumentToken, lastPrice, lastTradedQuantity,
                volumeTraded, averageTradedPrice, openInterest, openInterestDayHigh, openInterestDayLow,
                null, null, exchangeTimestamp, marketDepth, null);
    }

    public TickEntity(
            Instant time,
            long instrumentToken,
            BigDecimal lastPrice,
            Integer lastTradedQuantity,
            Long volumeTraded,
            BigDecimal averageTradedPrice,
            Long openInterest,
            Long openInterestDayHigh,
            Long openInterestDayLow,
            Instant exchangeTimestamp,
            OrderBookDepth marketDepth
    ) {
        this(
                null,
                time,
                time,
                instrumentToken,
                lastPrice,
                lastTradedQuantity,
                volumeTraded,
                averageTradedPrice,
                openInterest,
                openInterestDayHigh,
                openInterestDayLow,
                null,
                null,
                exchangeTimestamp,
                marketDepth,
                null
        );
    }

    public TickEntity(
            Instant time,
            long instrumentToken,
            BigDecimal lastPrice,
            Integer lastTradedQuantity,
            Long volumeTraded,
            BigDecimal averageTradedPrice,
            Long openInterest,
            Long openInterestDayHigh,
            Long openInterestDayLow,
            Instant exchangeTimestamp
    ) {
        this(
                null,
                time,
                time,
                instrumentToken,
                lastPrice,
                lastTradedQuantity,
                volumeTraded,
                averageTradedPrice,
                openInterest,
                openInterestDayHigh,
                openInterestDayLow,
                null,
                null,
                exchangeTimestamp,
                null,
                null
        );
    }

    /** Returns a copy with the resolved canonical instrument id attached; preserves the original tickId. */
    public TickEntity withCanonicalInstrumentId(String canonicalInstrumentId) {
        return new TickEntity(tickId, time, systemIngressTimestamp, instrumentToken, lastPrice,
                lastTradedQuantity, volumeTraded, averageTradedPrice, openInterest, openInterestDayHigh,
                openInterestDayLow, totalBuyQuantity, totalSellQuantity, exchangeTimestamp, marketDepth,
                canonicalInstrumentId);
    }

    public static UUID computeDeterministicTickId(
            long instrumentToken,
            Instant time,
            Instant systemIngressTimestamp,
            BigDecimal lastPrice,
            Integer lastTradedQuantity,
            Long volumeTraded,
            BigDecimal averageTradedPrice,
            Long openInterest,
            Long openInterestDayHigh,
            Long openInterestDayLow,
            Integer totalBuyQuantity,
            Integer totalSellQuantity,
            Instant exchangeTimestamp,
            OrderBookDepth marketDepth
    ) {
        String fingerprint = instrumentToken
                + "|" + (time != null ? time.toEpochMilli() + ":" + time.getNano() : "null")
                + "|" + (systemIngressTimestamp != null ? systemIngressTimestamp.toEpochMilli() + ":" + systemIngressTimestamp.getNano() : "null")
                + "|" + (lastPrice != null ? lastPrice.stripTrailingZeros().toPlainString() : "null")
                + "|" + lastTradedQuantity
                + "|" + volumeTraded
                + "|" + (averageTradedPrice != null ? averageTradedPrice.stripTrailingZeros().toPlainString() : "null")
                + "|" + openInterest
                + "|" + openInterestDayHigh
                + "|" + openInterestDayLow
                + "|" + totalBuyQuantity
                + "|" + totalSellQuantity
                + "|" + (exchangeTimestamp != null ? exchangeTimestamp.toEpochMilli() : "null")
                + "|" + (marketDepth != null ? extractDepthFingerprint(marketDepth) : "null");
        return UUID.nameUUIDFromBytes(fingerprint.getBytes(StandardCharsets.UTF_8));
    }

    public static UUID computeDeterministicTickId(
            long instrumentToken,
            Instant time,
            Instant systemIngressTimestamp,
            BigDecimal lastPrice,
            Integer lastTradedQuantity,
            Long volumeTraded,
            BigDecimal averageTradedPrice,
            Long openInterest,
            Long openInterestDayHigh,
            Long openInterestDayLow,
            Instant exchangeTimestamp,
            OrderBookDepth marketDepth
    ) {
        return computeDeterministicTickId(instrumentToken, time, systemIngressTimestamp, lastPrice,
                lastTradedQuantity, volumeTraded, averageTradedPrice, openInterest, openInterestDayHigh,
                openInterestDayLow, null, null, exchangeTimestamp, marketDepth);
    }

    private static String extractDepthFingerprint(OrderBookDepth depth) {
        StringBuilder sb = new StringBuilder(128);
        if (depth.bids() != null) {
            for (var b : depth.bids()) {
                if (b != null) {
                    sb.append(b.quantity()).append('@')
                            .append(b.price() != null ? b.price().stripTrailingZeros().toPlainString() : "0")
                            .append('#').append(b.orderCount()).append(';');
                }
            }
        }
        sb.append('/');
        if (depth.asks() != null) {
            for (var a : depth.asks()) {
                if (a != null) {
                    sb.append(a.quantity()).append('@')
                            .append(a.price() != null ? a.price().stripTrailingZeros().toPlainString() : "0")
                            .append('#').append(a.orderCount()).append(';');
                }
            }
        }
        return sb.toString();
    }
}