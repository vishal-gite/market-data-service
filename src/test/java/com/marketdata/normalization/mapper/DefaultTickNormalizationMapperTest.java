package com.marketdata.normalization.mapper;

import com.marketdata.ingestion.model.RawDepthLevel;
import com.marketdata.ingestion.model.RawMarketDepth;
import com.marketdata.ingestion.model.RawQuotePacket;
import com.marketdata.ingestion.model.RawTickType;
import com.marketdata.normalization.model.TimestampSource;
import com.marketdata.normalization.timestamp.ExchangeTimestampNormalizer;
import com.marketdata.normalization.unit.SegmentPriceUnitConverter;
import com.marketdata.normalization.unit.VolumeAndOiNormalizer;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class DefaultTickNormalizationMapperTest {

    private final SegmentPriceUnitConverter priceConverter = new SegmentPriceUnitConverter();
    private final DefaultTickNormalizationMapper mapper = new DefaultTickNormalizationMapper(
            priceConverter,
            new VolumeAndOiNormalizer(),
            new ExchangeTimestampNormalizer(),
            new DepthNormalizationMapper(priceConverter)
    );

    @Test
    void normalizesPricesQuantitiesDepthAndExchangeTimestamp() {
        Instant ingress = Instant.parse("2026-11-08T10:00:00Z");
        Instant exchange = Instant.parse("2026-11-08T09:59:59Z");
        Instant lastTraded = Instant.parse("2026-11-08T09:59:58Z");
        RawQuotePacket raw = new RawQuotePacket(
                123L, RawTickType.FULL_OI, 12345L, 10, 12000L, 500L,
                100, 80, 11000L, 13000L, 10000L, 10500L,
                900L, 1000L, 800L, exchange, lastTraded,
                new RawMarketDepth(
                        new RawDepthLevel[]{new RawDepthLevel(12, 12300, 2)},
                        new RawDepthLevel[]{new RawDepthLevel(8, 12400, 1)}
                ),
                1L
        );

        var event = mapper.mapToNormalizedEvent(raw, null, ingress);

        assertEquals(123L, event.tick().instrumentToken());
        assertEquals("123.45", event.tick().lastPrice().toPlainString());
        assertEquals(10, event.tick().lastTradedQuantity());
        assertEquals(500L, event.tick().totalVolume());
        assertEquals(900L, event.tick().openInterest());
        assertEquals(exchange, event.tick().exchangeTimestamp());
        // Task 2.17: the last-traded timestamp must remain distinct from (not overwritten/dropped
        // in favour of) the exchange timestamp when both are present on the wire.
        assertEquals(lastTraded, event.tick().lastTradedTimestamp());
        assertEquals(TimestampSource.EXCHANGE_WIRE, event.tick().timestampSource());
        assertEquals(ingress, event.tick().systemIngressTimestamp());
        assertEquals("123.00", event.tick().marketDepth().bids()[0].price().toPlainString());
        assertEquals("124.00", event.tick().marketDepth().asks()[0].price().toPlainString());
    }

    @Test
    void usesMissingTimestampSourceWhenExchangeTimestampIsAbsent() {
        Instant ingress = Instant.parse("2026-11-08T10:00:00Z");
        RawQuotePacket raw = new RawQuotePacket(
                321L, RawTickType.LTP, 12345L, 0, 0, 0, 0, 0,
                0, 0, 0, 0, 0, 0, 0, null, null, null, 1L
        );

        var event = mapper.mapToNormalizedEvent(raw, null, ingress);

        assertNull(event.tick().exchangeTimestamp());
        assertNull(event.tick().lastTradedTimestamp());
        assertEquals(TimestampSource.MISSING, event.tick().timestampSource());
        assertEquals("123.45", event.tick().lastPrice().toPlainString());
        assertNull(event.tick().totalVolume());
        assertNull(event.tick().lastTradedQuantity());
        assertNull(event.totalBuyQuantity());
        assertNull(event.totalSellQuantity());
        // Regression (data quality audit): an LTP packet carries no averagePrice/OHLC fields on
        // the wire; these must surface as null, not a fabricated zero, so a later LTP tick can
        // never silently overwrite a correct previously-cached quote snapshot's OHLC with zeros.
        assertNull(event.tick().averagePrice());
        assertNull(event.dayOpen());
        assertNull(event.dayHigh());
        assertNull(event.dayLow());
        assertNull(event.previousClose());
    }

    @Test
    void indexQuotePacketExposesOhlcButNotAveragePriceSinceTheWireFormatOmitsIt() {
        Instant ingress = Instant.parse("2026-11-08T10:00:00Z");
        RawQuotePacket raw = new RawQuotePacket(
                789L, RawTickType.INDEX_QUOTE, 12345L, 0, 0, 0, 0, 0,
                11000L, 13000L, 10000L, 10500L, 0, 0, 0, null, null, null, 1L
        );

        var event = mapper.mapToNormalizedEvent(raw, null, ingress);

        assertNull(event.tick().averagePrice());
        assertEquals("110.00", event.dayOpen().toPlainString());
        assertEquals("130.00", event.dayHigh().toPlainString());
        assertEquals("100.00", event.dayLow().toPlainString());
        assertEquals("105.00", event.previousClose().toPlainString());
    }

    @Test
    void fullOiPacketExposesAveragePriceAndOhlcSinceTheWireFormatCarriesBoth() {
        Instant ingress = Instant.parse("2026-11-08T10:00:00Z");
        RawQuotePacket raw = new RawQuotePacket(
                123L, RawTickType.FULL_OI, 12345L, 10, 12000L, 500L,
                100, 80, 11000L, 13000L, 10000L, 10500L,
                900L, 1000L, 800L, null, null, null, 1L
        );

        var event = mapper.mapToNormalizedEvent(raw, null, ingress);

        assertEquals("120.00", event.tick().averagePrice().toPlainString());
        assertEquals("110.00", event.dayOpen().toPlainString());
        assertEquals("130.00", event.dayHigh().toPlainString());
        assertEquals("100.00", event.dayLow().toPlainString());
        assertEquals("105.00", event.previousClose().toPlainString());
    }

    @Test
    void clampsExchangeTimestampThatExceedsPermittedFutureSkew() {
        Instant ingress = Instant.parse("2026-11-08T10:00:00Z");
        Instant futureExchange = ingress.plusSeconds(3600);
        RawQuotePacket raw = new RawQuotePacket(
                456L, RawTickType.FULL_OI, 12345L, 10, 12000L, 500L,
                100, 80, 11000L, 13000L, 10000L, 10500L,
                900L, 1000L, 800L, futureExchange, null, null, 1L
        );

        var event = mapper.mapToNormalizedEvent(raw, null, ingress);

        assertEquals(ingress, event.tick().exchangeTimestamp());
        assertEquals(ingress, event.tick().systemIngressTimestamp());
        assertEquals(TimestampSource.CLAMPED_SKEW, event.tick().timestampSource());
    }
}
