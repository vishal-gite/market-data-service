package com.marketdata.normalization.mapper;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.common.models.OrderBookDepth;
import com.marketdata.ingestion.model.RawQuotePacket;
import com.marketdata.ingestion.model.RawTickType;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.normalization.model.EnrichedNormalizedEvent;
import com.marketdata.normalization.model.NormalizationContext;
import com.marketdata.normalization.model.PriceScaleSpec;
import com.marketdata.normalization.timestamp.TimestampNormalizer;
import com.marketdata.normalization.timestamp.TimestampNormalizer.ResolvedTimestamp;
import com.marketdata.normalization.unit.PriceUnitConverter;
import com.marketdata.normalization.unit.VolumeAndOiNormalizer;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Instant;

@Component
public class DefaultTickNormalizationMapper implements TickNormalizationMapper {

    private final PriceUnitConverter priceConverter;
    private final VolumeAndOiNormalizer volumeNormalizer;
    private final TimestampNormalizer timestampNormalizer;
    private final DepthNormalizationMapper depthMapper;

    public DefaultTickNormalizationMapper(
            PriceUnitConverter priceConverter,
            VolumeAndOiNormalizer volumeNormalizer,
            TimestampNormalizer timestampNormalizer,
            DepthNormalizationMapper depthMapper
    ) {
        this.priceConverter = priceConverter;
        this.volumeNormalizer = volumeNormalizer;
        this.timestampNormalizer = timestampNormalizer;
        this.depthMapper = depthMapper;
    }

    @Override
    public EnrichedNormalizedEvent mapToNormalizedEvent(
            RawQuotePacket rawPacket,
            Instrument resolvedInstrument,
            Instant systemIngressTime
    ) {
        RawTickType tickType = rawPacket.tickType();
        PriceScaleSpec scaleSpec = priceConverter.resolveScaleSpec(resolvedInstrument);

        ResolvedTimestamp resolvedTs = timestampNormalizer.normalizeTimestamp(
                rawPacket.exchangeTimestamp(),
                systemIngressTime,
                tickType
        );

        NormalizationContext context = new NormalizationContext(
                rawPacket.instrumentToken(),
                resolvedInstrument,
                scaleSpec,
                resolvedTs.systemIngressTimestamp(),
                resolvedTs.exchangeTimestamp(),
                resolvedTs.source(),
                rawPacket.ingressNanos()
        );

        BigDecimal lastPrice = priceConverter.toNormalizedPrice(rawPacket.lastPricePaise(), scaleSpec);
        BigDecimal averagePrice = priceConverter.toNormalizedPrice(rawPacket.averageTradedPricePaise(), scaleSpec);
        BigDecimal openPrice = priceConverter.toNormalizedPrice(rawPacket.openPricePaise(), scaleSpec);
        BigDecimal highPrice = priceConverter.toNormalizedPrice(rawPacket.highPricePaise(), scaleSpec);
        BigDecimal lowPrice = priceConverter.toNormalizedPrice(rawPacket.lowPricePaise(), scaleSpec);
        BigDecimal closePrice = priceConverter.toNormalizedPrice(rawPacket.closePricePaise(), scaleSpec);

        Integer lastTradedQty = volumeNormalizer.normalizeLastTradedQuantity(rawPacket.lastTradedQuantity(), tickType);
        Long cumulativeVolume = volumeNormalizer.normalizeCumulativeVolume(rawPacket.volumeTraded(), tickType);
        Long openInterest = volumeNormalizer.normalizeOpenInterest(rawPacket.openInterest(), tickType);
        Long oiHigh = volumeNormalizer.normalizeOpenInterest(rawPacket.openInterestDayHigh(), tickType);
        Long oiLow = volumeNormalizer.normalizeOpenInterest(rawPacket.openInterestDayLow(), tickType);
        Integer totalBuyQty = volumeNormalizer.normalizeOrderBookTotalQuantity(rawPacket.totalBuyQuantity(), tickType);
        Integer totalSellQty = volumeNormalizer.normalizeOrderBookTotalQuantity(rawPacket.totalSellQuantity(), tickType);

        OrderBookDepth orderBookDepth = depthMapper.mapDepth(rawPacket.depth(), scaleSpec);

        NormalizedTick normalizedTick = new NormalizedTick(
                rawPacket.instrumentToken(),
                resolvedTs.systemIngressTimestamp(),
                lastPrice,
                lastTradedQty,
                cumulativeVolume,
                averagePrice,
                openInterest,
                oiHigh,
                oiLow,
                resolvedTs.exchangeTimestamp(),
                resolvedTs.source(),
                orderBookDepth,
                totalBuyQty,
                totalSellQty
        );

        return new EnrichedNormalizedEvent(
                normalizedTick,
                tickType,
                openPrice,
                highPrice,
                lowPrice,
                closePrice,
                totalBuyQty,
                totalSellQty,
                orderBookDepth,
                context
        );
    }
}