package com.marketdata.instrument.controller.exception;

public class MasterValidationException extends RuntimeException {
    public MasterValidationException(String message) {
        super(message);
    }
}