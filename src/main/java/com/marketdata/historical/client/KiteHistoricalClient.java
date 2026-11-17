package com.marketdata.historical.client;

import com.marketdata.historical.model.HistoricalCandleRecord;
import com.marketdata.historical.model.HistoricalInterval;

import java.time.Instant;
import java.util.List;

public interface KiteHistoricalClient extends HistoricalDataProvider {
    boolean isEntitlementActive();
}