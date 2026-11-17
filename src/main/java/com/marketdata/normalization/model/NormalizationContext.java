package com.marketdata.normalization.model;

import com.marketdata.instrument.model.Instrument;

import java.time.Instant;
import java.util.Objects;

public record NormalizationContext(
        long instrumentToken,
        Instrument instrument,
        PriceScaleSpec priceScaleSpec,
        Instant systemIngressTimestamp,
        Instant resolvedExchangeTimestamp,
        TimestampSource timestampSource,
        long ingressNanos
) {
    public NormalizationContext {
        Objects.requireNonNull(priceScaleSpec, "priceScaleSpec cannot be null");
        Objects.requireNonNull(systemIngressTimestamp, "systemIngressTimestamp cannot be null");
        Objects.requireNonNull(timestampSource, "timestampSource cannot be null");
    }

    public boolean isKnownInstrument() {
        return instrument != null;
    }

    public String getExchange() {
        return instrument != null ? instrument.exchange() : "UNKNOWN";
    }

    public String getSegment() {
        return instrument != null ? instrument.segment() : "UNKNOWN";
    }

    public String getTradingSymbol() {
        return instrument != null ? instrument.tradingSymbol() : String.valueOf(instrumentToken);
    }
}