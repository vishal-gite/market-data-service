package com.marketdata.common.exceptions;

public class DataCorruptException extends MarketDataBaseException {
    public DataCorruptException(String message) {
        super(message, false);
    }
}