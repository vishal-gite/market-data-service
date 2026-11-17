package com.marketdata.ingestion.service;

import com.marketdata.ingestion.model.IngestionStats;
import com.marketdata.ingestion.model.RawPacketEnvelope;

public interface MarketDataIngestionService {
    void handleIncomingBinaryFrame(byte[] payload, String connectionId);
    void handleIncomingBinarySlice(byte[] payload, int offset, int length, String connectionId);
    IngestionStats getLiveIngestionStats();
}