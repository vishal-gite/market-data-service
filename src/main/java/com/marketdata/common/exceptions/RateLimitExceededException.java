package com.marketdata.common.exceptions;

public class RateLimitExceededException extends MarketDataBaseException {
    public RateLimitExceededException(String message) {
        super(message, true);
    }
}