package com.marketdata.normalization.timestamp;

import com.marketdata.ingestion.model.RawTickType;
import com.marketdata.normalization.model.TimestampSource;

import java.time.Instant;

public interface TimestampNormalizer {
    /**
     * Part 5 (Prompt 5 of 5) / E1, closes KI-62: {@code rawLastTradedTimestamp} is accepted so
     * implementations can distinguish a genuine exchange-wire timestamp from a last-traded
     * timestamp substitution and label the resolved source accordingly (see
     * {@code TimestampSource.LAST_TRADED_FALLBACK}), instead of only ever being able to label a
     * present value {@code EXCHANGE_WIRE}.
     */
    ResolvedTimestamp normalizeTimestamp(
            Instant rawExchangeTimestamp,
            Instant rawLastTradedTimestamp,
            Instant systemIngressTimestamp,
            RawTickType tickType
    );

    record ResolvedTimestamp(
            Instant exchangeTimestamp,
            Instant systemIngressTimestamp,
            TimestampSource source
    ) {}
}