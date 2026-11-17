package com.marketdata.historical.client;

public class HistoricalClientException extends RuntimeException {
    private final boolean retryable;

    public HistoricalClientException(String message) {
        this(message, null, false);
    }

    public HistoricalClientException(String message, Throwable cause) {
        this(message, cause, false);
    }

    public HistoricalClientException(String message, Throwable cause, boolean retryable) {
        super(message, cause);
        this.retryable = retryable;
    }

    public boolean retryable() {
        return retryable;
    }
}