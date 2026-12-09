package com.marketdata.normalization.timestamp;

import com.marketdata.ingestion.model.RawTickType;
import com.marketdata.normalization.model.TimestampSource;
import com.marketdata.normalization.timestamp.TimestampNormalizer.ResolvedTimestamp;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class ExchangeTimestampNormalizerTest {

    private final ExchangeTimestampNormalizer normalizer = new ExchangeTimestampNormalizer();

    @Test
    void preservesExchangeTimestampForThirtyTwoByteIndexQuoteVariant() {
        // Kite's 32-byte Index Quote packet (e.g. NIFTY 50 / NIFTY BANK) carries a real
        // exchange timestamp; the normalizer must not discard it as "never on wire".
        Instant ingress = Instant.parse("2026-11-08T10:00:00Z");
        Instant exchange = Instant.parse("2026-11-08T09:59:59Z");

        ResolvedTimestamp resolved = normalizer.normalizeTimestamp(exchange, null, ingress, RawTickType.INDEX_QUOTE);

        assertEquals(exchange, resolved.exchangeTimestamp());
        assertEquals(TimestampSource.EXCHANGE_WIRE, resolved.source());
    }

    @Test
    void usesMissingWhenIndexQuoteCarriesNoExchangeTimestamp() {
        // Kite's 28-byte Index Quote variant has no exchange timestamp field at all,
        // so the decoder passes null for this packet type.
        Instant ingress = Instant.parse("2026-11-08T10:00:00Z");

        ResolvedTimestamp resolved = normalizer.normalizeTimestamp(null, null, ingress, RawTickType.INDEX_QUOTE);

        assertNull(resolved.exchangeTimestamp());
        assertEquals(TimestampSource.MISSING, resolved.source());
    }

    @Test
    void ltpPacketsNeverCarryExchangeTimestampOnWire() {
        Instant ingress = Instant.parse("2026-11-08T10:00:00Z");

        ResolvedTimestamp resolved = normalizer.normalizeTimestamp(null, null, ingress, RawTickType.LTP);

        assertNull(resolved.exchangeTimestamp());
        assertEquals(TimestampSource.MISSING, resolved.source());
    }

    @Test
    void quotePacketsNeverCarryExchangeTimestampOnWire() {
        Instant ingress = Instant.parse("2026-11-08T10:00:00Z");

        ResolvedTimestamp resolved = normalizer.normalizeTimestamp(null, null, ingress, RawTickType.QUOTE);

        assertNull(resolved.exchangeTimestamp());
        assertEquals(TimestampSource.MISSING, resolved.source());
    }

    @Test
    void fallsBackToLastTradedTimestampWithDistinctSourceLabelWhenExchangeTimestampAbsent() {
        // Part 5 (Prompt 5 of 5) / E1, closes KI-62: the resolved value still falls back to the
        // last-traded timestamp (preserving pre-existing behaviour for downstream event-time
        // ordering), but the source must be LAST_TRADED_FALLBACK, never EXCHANGE_WIRE -- a
        // substituted value must not be mislabeled as genuine wire-sourced provenance.
        Instant ingress = Instant.parse("2026-11-08T10:00:00Z");
        Instant lastTraded = Instant.parse("2026-11-08T09:59:50Z");

        ResolvedTimestamp resolved = normalizer.normalizeTimestamp(null, lastTraded, ingress, RawTickType.FULL_OI);

        assertEquals(lastTraded, resolved.exchangeTimestamp());
        assertEquals(TimestampSource.LAST_TRADED_FALLBACK, resolved.source());
    }

    @Test
    void genuineExchangeTimestampTakesPriorityOverLastTradedTimestampWhenBothPresent() {
        Instant ingress = Instant.parse("2026-11-08T10:00:00Z");
        Instant exchange = Instant.parse("2026-11-08T09:59:59Z");
        Instant lastTraded = Instant.parse("2026-11-08T09:59:50Z");

        ResolvedTimestamp resolved = normalizer.normalizeTimestamp(exchange, lastTraded, ingress, RawTickType.FULL_OI);

        assertEquals(exchange, resolved.exchangeTimestamp());
        assertEquals(TimestampSource.EXCHANGE_WIRE, resolved.source());
    }

    @Test
    void clampsLastTradedTimestampFallbackThatExceedsPermittedFutureSkew() {
        Instant ingress = Instant.parse("2026-11-08T10:00:00Z");
        Instant futureLastTraded = ingress.plusSeconds(3600);

        ResolvedTimestamp resolved = normalizer.normalizeTimestamp(null, futureLastTraded, ingress, RawTickType.FULL_OI);

        assertEquals(ingress, resolved.exchangeTimestamp());
        assertEquals(TimestampSource.CLAMPED_SKEW, resolved.source());
    }

    @Test
    void missingWhenNeitherExchangeNorLastTradedTimestampIsAvailable() {
        Instant ingress = Instant.parse("2026-11-08T10:00:00Z");

        ResolvedTimestamp resolved = normalizer.normalizeTimestamp(null, null, ingress, RawTickType.FULL_OI);

        assertNull(resolved.exchangeTimestamp());
        assertEquals(TimestampSource.MISSING, resolved.source());
    }
}
