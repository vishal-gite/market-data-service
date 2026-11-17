package com.marketdata.connectivity.exception;

import com.marketdata.common.exceptions.MarketDataBaseException;

public class ConnectivityException extends MarketDataBaseException {
    public ConnectivityException(String message) {
        super(message, true);
    }

    public ConnectivityException(String message, Throwable cause) {
        super(message, cause, true);
    }
}