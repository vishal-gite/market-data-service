package com.marketdata.normalization.timestamp;

import com.marketdata.common.constants.MarketTimeConstants;
import com.marketdata.ingestion.model.RawTickType;
import com.marketdata.normalization.model.TimestampSource;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;

@Component
public class ExchangeTimestampNormalizer implements TimestampNormalizer {

    private static final Instant MIN_VALID_EXCHANGE_INSTANT = Instant.ofEpochSecond(1577836800L); // Jan 1, 2020
    private static final Duration MAX_FUTURE_SKEW = Duration.ofMillis(MarketTimeConstants.MAX_PERMISSIBLE_CLOCK_SKEW_MS);

    @Override
    public ResolvedTimestamp normalizeTimestamp(
            Instant rawExchangeTimestamp,
            Instant rawLastTradedTimestamp,
            Instant systemIngressTimestamp,
            RawTickType tickType
    ) {
        // 1. Packet types that never carry exchange timestamps on wire.
        // NOTE: INDEX_QUOTE is intentionally excluded here. Kite's 28-byte Index Quote
        // variant carries no exchange timestamp, but the 32-byte Index Quote variant
        // does (see KiteBinaryPacketDecoder#parseIndexQuotePacket), so RawQuotePacket's
        // exchangeTimestamp() is populated only when the wire actually carried it. That
        // distinction must flow through the null-check below rather than being
        // unconditionally discarded here, otherwise index instruments (e.g. NIFTY 50,
        // NIFTY BANK) delivered via the 32-byte variant always lose their exchange
        // timestamp and fall back to MISSING, degrading out-of-order detection and
        // candle event-time accuracy for those instruments.
        if (tickType == RawTickType.LTP || tickType == RawTickType.QUOTE) {
            return new ResolvedTimestamp(null, systemIngressTimestamp, TimestampSource.MISSING);
        }

        // 2. Genuine exchange-wire timestamp present and valid: it always takes priority over
        // the last-traded timestamp, clamping it for future skew exactly as before.
        if (rawExchangeTimestamp != null && !rawExchangeTimestamp.isBefore(MIN_VALID_EXCHANGE_INSTANT)) {
            if (rawExchangeTimestamp.isAfter(systemIngressTimestamp.plus(MAX_FUTURE_SKEW))) {
                return new ResolvedTimestamp(systemIngressTimestamp, systemIngressTimestamp, TimestampSource.CLAMPED_SKEW);
            }
            return new ResolvedTimestamp(rawExchangeTimestamp, systemIngressTimestamp, TimestampSource.EXCHANGE_WIRE);
        }

        // 3. Part 5 (Prompt 5 of 5) / E1, closes KI-62: no genuine exchange timestamp was
        // present on the wire. Previously the decoder silently substituted the last-traded
        // timestamp for the exchange timestamp before this normalizer ever saw it, so this
        // method always (incorrectly) labeled the substituted value EXCHANGE_WIRE. The decoder
        // no longer performs that substitution -- it is now performed here, correctly labeled
        // TimestampSource.LAST_TRADED_FALLBACK, so downstream consumers of the timestamp
        // *source* (not just its value) can distinguish a genuine wire-sourced exchange
        // timestamp from a substituted one.
        if (rawLastTradedTimestamp != null && !rawLastTradedTimestamp.isBefore(MIN_VALID_EXCHANGE_INSTANT)) {
            if (rawLastTradedTimestamp.isAfter(systemIngressTimestamp.plus(MAX_FUTURE_SKEW))) {
                return new ResolvedTimestamp(systemIngressTimestamp, systemIngressTimestamp, TimestampSource.CLAMPED_SKEW);
            }
            return new ResolvedTimestamp(rawLastTradedTimestamp, systemIngressTimestamp, TimestampSource.LAST_TRADED_FALLBACK);
        }

        // 4. Neither a genuine exchange timestamp nor a usable last-traded timestamp fallback
        // is available.
        return new ResolvedTimestamp(null, systemIngressTimestamp, TimestampSource.MISSING);
    }
}