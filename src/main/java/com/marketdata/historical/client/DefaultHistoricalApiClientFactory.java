package com.marketdata.historical.client;

import com.zerodhatech.kiteconnect.KiteConnect;
import com.zerodhatech.kiteconnect.kitehttp.exceptions.KiteException;
import com.zerodhatech.models.HistoricalData;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.Date;

@Component
public class DefaultHistoricalApiClientFactory implements HistoricalApiClientFactory {

    @Override
    public HistoricalData getHistoricalData(
            KiteConnect kiteConnect,
            Date from,
            Date to,
            String instrumentToken,
            String interval,
            boolean continuous,
            boolean fetchOpenInterest
    ) throws KiteException, IOException {
        return kiteConnect.getHistoricalData(from, to, instrumentToken, interval, continuous, fetchOpenInterest);
    }
}
