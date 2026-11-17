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
        // 1. Packet types that never carry exchange timestamps on wire
        if (tickType == RawTickType.LTP || tickType == RawTickType.QUOTE || tickType == RawTickType.INDEX_QUOTE) {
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