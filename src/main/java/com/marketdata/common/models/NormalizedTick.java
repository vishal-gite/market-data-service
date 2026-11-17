package com.marketdata.common.models;

import com.marketdata.normalization.model.TimestampSource;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;

public record NormalizedTick(
        long instrumentToken,
        Instant systemIngressTimestamp,
        BigDecimal lastPrice,
        Integer lastTradedQuantity,
        Long totalVolume,
        BigDecimal averagePrice,
        Long openInterest,
        Long oiDayHigh,
        Long oiDayLow,
        Instant exchangeTimestamp,
        TimestampSource timestampSource,
        OrderBookDepth marketDepth,
        Integer totalBuyQuantity,
        Integer totalSellQuantity
) {
    public NormalizedTick {
        Objects.requireNonNull(systemIngressTimestamp, "systemIngressTimestamp cannot be null");
        Objects.requireNonNull(lastPrice, "lastPrice cannot be null");
        Objects.requireNonNull(timestampSource, "timestampSource cannot be null");
    }

    public NormalizedTick(
            long instrumentToken,
            Instant systemIngressTimestamp,
            BigDecimal lastPrice,
            Integer lastTradedQuantity,
            Long totalVolume,
            BigDecimal averagePrice,
            Long openInterest,
            Long oiDayHigh,
            Long oiDayLow,
            Instant exchangeTimestamp,
            TimestampSource timestampSource,
            OrderBookDepth marketDepth
    ) {
        this(instrumentToken, systemIngressTimestamp, lastPrice, lastTradedQuantity, totalVolume,
                averagePrice, openInterest, oiDayHigh, oiDayLow, exchangeTimestamp, timestampSource,
                marketDepth, null, null);
    }

    public static NormalizedTick withoutDepth(
            long token,
            Instant ingressTime,
            BigDecimal lastPrice,
            Integer lastQty,
            Long totalVolume,
            BigDecimal avgPrice,
            Long oi,
            Long oiHigh,
            Long oiLow,
            Instant exchangeTime,
            TimestampSource source
    ) {
        return new NormalizedTick(
                token,
                ingressTime,
                lastPrice,
                lastQty,
                totalVolume,
                avgPrice,
                oi,
                oiHigh,
                oiLow,
                exchangeTime,
                source,
                null,
                null,
                null
        );
    }
}