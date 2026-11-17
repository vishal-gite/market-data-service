package com.marketdata.calendar.controller.exception;

public class NonTradingDayException extends RuntimeException {
    public NonTradingDayException(String message) {
        super(message);
    }
}