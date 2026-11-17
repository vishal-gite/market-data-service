package com.marketdata.historical.dhan;

public class DhanHttpException extends RuntimeException {
    private final int statusCode;
    private final boolean retryable;

    public DhanHttpException(int statusCode, boolean retryable) {
        super("Dhan historical request failed with HTTP status " + statusCode);
        this.statusCode = statusCode;
        this.retryable = retryable;
    }

    public DhanHttpException(boolean retryable) {
        super("Dhan historical request failed due to a network error");
        this.statusCode = 0;
        this.retryable = retryable;
    }

    public int statusCode() { return statusCode; }
    public boolean retryable() { return retryable; }
}
