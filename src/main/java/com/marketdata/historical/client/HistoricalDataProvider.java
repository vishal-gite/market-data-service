package com.marketdata.historical.client;

import com.marketdata.historical.model.HistoricalCandleRecord;
import com.marketdata.historical.model.HistoricalInterval;

import java.time.Instant;
import java.util.List;

public interface HistoricalDataProvider {
    List<HistoricalCandleRecord> fetchCandles(
            long instrumentToken,
            Instant from,
            Instant to,
            HistoricalInterval interval,
            boolean continuous,
            boolean fetchOpenInterest
    );
}
