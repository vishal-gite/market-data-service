package com.marketdata.normalization.mapper;

import com.marketdata.ingestion.model.RawQuotePacket;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.normalization.model.EnrichedNormalizedEvent;

import java.time.Instant;

public interface TickNormalizationMapper {
    EnrichedNormalizedEvent mapToNormalizedEvent(
            RawQuotePacket rawPacket,
            Instrument resolvedInstrument,
            Instant systemIngressTime
    );
}