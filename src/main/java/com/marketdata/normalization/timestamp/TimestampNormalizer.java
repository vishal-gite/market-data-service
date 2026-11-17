package com.marketdata.normalization.timestamp;

import com.marketdata.ingestion.model.RawTickType;
import com.marketdata.normalization.model.TimestampSource;

import java.time.Instant;

public interface TimestampNormalizer {
    ResolvedTimestamp normalizeTimestamp(Instant rawExchangeTimestamp, Instant systemIngressTimestamp, RawTickType tickType);

    record ResolvedTimestamp(
            Instant exchangeTimestamp,
            Instant systemIngressTimestamp,
            TimestampSource source
    ) {}
}