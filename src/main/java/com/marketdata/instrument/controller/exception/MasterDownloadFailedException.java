package com.marketdata.instrument.controller.exception;

public class MasterDownloadFailedException extends RuntimeException {
    public MasterDownloadFailedException(String message) {
        super(message);
    }
    public MasterDownloadFailedException(String message, Throwable cause) {
        super(message, cause);
    }
}