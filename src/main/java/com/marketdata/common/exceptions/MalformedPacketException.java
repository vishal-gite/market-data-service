package com.marketdata.common.exceptions;

public class MalformedPacketException extends MarketDataBaseException {
    public MalformedPacketException(String message) {
        super(message, false);
    }
    public MalformedPacketException(String message, Throwable cause) {
        super(message, cause, false);
    }
}