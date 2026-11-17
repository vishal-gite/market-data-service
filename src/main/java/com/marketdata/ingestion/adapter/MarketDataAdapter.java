package com.marketdata.ingestion.adapter;

import com.marketdata.ingestion.model.RawQuotePacket;

public interface MarketDataAdapter {
    void routeRawPacket(RawQuotePacket rawPacket);
}