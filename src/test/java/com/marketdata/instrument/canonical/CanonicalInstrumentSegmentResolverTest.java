package com.marketdata.instrument.canonical;

import com.marketdata.calendar.model.MarketSegment;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CanonicalInstrumentSegmentResolverTest {

    @Test
    void resolvesNseEquityExchangeCode() {
        assertEquals(Optional.of(MarketSegment.NSE_EQUITY),
                CanonicalInstrumentSegmentResolver.resolve(instrument("NSE")));
    }

    @Test
    void resolvesNseFnoExchangeCode() {
        assertEquals(Optional.of(MarketSegment.NSE_FNO),
                CanonicalInstrumentSegmentResolver.resolve(instrument("NFO")));
    }

    @Test
    void resolvesBseEquityAndBseFnoExchangeCodes() {
        assertEquals(Optional.of(MarketSegment.BSE_EQUITY),
                CanonicalInstrumentSegmentResolver.resolve(instrument("BSE")));
        assertEquals(Optional.of(MarketSegment.BSE_FNO),
                CanonicalInstrumentSegmentResolver.resolve(instrument("BFO")));
    }

    @Test
    void resolvesMcxCommodityExchangeCode() {
        assertEquals(Optional.of(MarketSegment.MCX_COMMODITY),
                CanonicalInstrumentSegmentResolver.resolve(instrument("MCX")));
    }

    @Test
    void isCaseInsensitive() {
        assertEquals(Optional.of(MarketSegment.NSE_FNO),
                CanonicalInstrumentSegmentResolver.resolve(instrument("nfo")));
    }

    @Test
    void leavesUnrecognizedExchangeCodeUnresolvedRatherThanGuessing() {
        assertTrue(CanonicalInstrumentSegmentResolver.resolve(instrument("UNKNOWN_EXCHANGE")).isEmpty());
    }

    @Test
    void returnsEmptyForNullInstrument() {
        assertTrue(CanonicalInstrumentSegmentResolver.resolve(null).isEmpty());
    }

    private static CanonicalInstrument instrument(String exchange) {
        Instant now = Instant.now();
        return new CanonicalInstrument(
                UUID.randomUUID(), InstrumentClass.EQUITY, "RELIANCE", null, null, null,
                exchange, "EQ", 1, new BigDecimal("0.05"), "RELIANCE",
                CanonicalInstrumentStatus.ACTIVE, null, null, now, now);
    }
}
