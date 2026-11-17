package com.marketdata.common.exceptions;

public class CircuitBreakerException extends MarketDataBaseException {
    public CircuitBreakerException(String message) {
        super(message, true);
    }
}