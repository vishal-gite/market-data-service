package com.marketdata.historical.client;

import com.zerodhatech.kiteconnect.KiteConnect;
import com.zerodhatech.kiteconnect.kitehttp.exceptions.KiteException;
import com.zerodhatech.models.HistoricalData;

import java.io.IOException;
import java.util.Date;

public interface HistoricalApiClientFactory {
    HistoricalData getHistoricalData(
            KiteConnect kiteConnect,
            Date from,
            Date to,
            String instrumentToken,
            String interval,
            boolean continuous,
            boolean fetchOpenInterest
    ) throws KiteException, IOException;
}
