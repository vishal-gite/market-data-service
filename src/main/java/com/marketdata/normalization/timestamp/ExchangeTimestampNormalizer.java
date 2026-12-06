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

        // 2. Null or un-traded zero-epoch contracts
        if (rawExchangeTimestamp == null || rawExchangeTimestamp.isBefore(MIN_VALID_EXCHANGE_INSTANT)) {
            return new ResolvedTimestamp(null, systemIngressTimestamp, TimestampSource.MISSING);
        }

        // 3. Clamp future-skew timestamps to the local ingress time.
        if (rawExchangeTimestamp.isAfter(systemIngressTimestamp.plus(MAX_FUTURE_SKEW))) {
            return new ResolvedTimestamp(systemIngressTimestamp, systemIngressTimestamp, TimestampSource.CLAMPED_SKEW);
        }

        return new ResolvedTimestamp(rawExchangeTimestamp, systemIngressTimestamp, TimestampSource.EXCHANGE_WIRE);
    }
}