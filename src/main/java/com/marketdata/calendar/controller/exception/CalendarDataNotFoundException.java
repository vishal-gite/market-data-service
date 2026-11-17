package com.marketdata.calendar.controller.exception;

public class CalendarDataNotFoundException extends RuntimeException {
    public CalendarDataNotFoundException(String message) {
        super(message);
    }
}