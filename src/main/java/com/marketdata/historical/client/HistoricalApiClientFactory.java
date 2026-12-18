package com.marketdata.historical.client;

import com.marketdata.connectivity.session.BrokerSessionClient.Credentials;
import com.zerodhatech.kiteconnect.kitehttp.exceptions.KiteException;
import com.zerodhatech.models.HistoricalData;

import java.io.IOException;
import java.util.Date;

public interface HistoricalApiClientFactory {
    HistoricalData getHistoricalData(
            Credentials credentials,
            Date from,
            Date to,
            String instrumentToken,
            String interval,
            boolean continuous,
            boolean fetchOpenInterest
    ) throws KiteException, IOException;
}
