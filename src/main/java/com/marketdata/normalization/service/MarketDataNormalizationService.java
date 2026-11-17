package com.marketdata.normalization.service;

import com.marketdata.ingestion.model.RawQuotePacket;
import com.marketdata.normalization.model.NormalizationResult;

public interface MarketDataNormalizationService {
    NormalizationResult normalizeAndRoute(RawQuotePacket rawPacket);
}